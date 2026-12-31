import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type OriginRef, originKey } from "@gajae-gateway/protocol";
import { createLaneJobRecord, LANE_JOB_SCHEMA_VERSION, parseLaneJobRecord } from "@gajae-gateway/subsession";
import { MonitorRegistry } from "../src/monitors/registry";
import { runRestore } from "../src/ops/restore";
import { FORK_LATEST_SCHEMA_VERSION, LATEST_SCHEMA_VERSION, Store } from "../src/store";
import { HISTORY_RETENTION_MS } from "../src/store/groups/inbox";

function dropFirstmateApprovalSchema(database: Database): void {
	// Drop dependent receipts before attribution; SQLite also removes each table's immutable triggers.
	database.exec(
		"DROP TABLE firstmate_abandonments; DROP TABLE firstmate_release_receipts; DROP TABLE firstmate_release_intents; DROP TABLE firstmate_approvals;",
	);
}

function dropFirstmateSchema(database: Database): void {
	dropFirstmateApprovalSchema(database);
	database.exec("DROP TABLE firstmate_attempts; DROP TABLE firstmate_assignments;");
}

test("coverage storage fences schema-45 binaries on fresh databases and upgrades", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-coverage-schema-"));
	const path = join(directory, "gateway.db");
	try {
		const fresh = await Store.open(path);
		try {
			expect(fresh.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		} finally {
			fresh.close();
		}

		const legacy = new Database(path);
		try {
			legacy.exec(
				"ALTER TABLE monitors DROP COLUMN publication_json; DELETE FROM schema_migrations WHERE version > 45;",
			);
			legacy.query("INSERT INTO meta (key, value) VALUES (?, ?)").run("monitor_continuous_coverage:existing", "true");
		} finally {
			legacy.close();
		}

		for (let reopen = 0; reopen < 2; reopen++) {
			const upgraded = await Store.open(path);
			try {
				expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
				expect(upgraded.core.metaGet("monitor_continuous_coverage:existing")).toBe("true");
			} finally {
				upgraded.close();
			}
		}

		const persisted = new Database(path, { readonly: true });
		try {
			// Old binaries read the raw maximum before allowing any migrations or work; fork rows move it past 1000.
			expect(persisted.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({
				version: FORK_LATEST_SCHEMA_VERSION,
			});
			expect(
				persisted.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get(),
			).toEqual({
				version: LATEST_SCHEMA_VERSION,
			});
			expect(
				persisted.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = ?").get(LATEST_SCHEMA_VERSION),
			).toEqual({
				count: 1,
			});
			expect(
				persisted
					.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = ?")
					.get(FORK_LATEST_SCHEMA_VERSION),
			).toEqual({
				count: 1,
			});
		} finally {
			persisted.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 54 fences operator_cancelled receipts across upgrades, sweep, and adapter replay", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-cancel-schema-"));
	const path = join(directory, "gateway.db");
	const originKey = "discord:dm:owner";
	const messageId = "cancelled-before-upgrade";
	try {
		const fresh = await Store.open(path);
		try {
			expect(fresh.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			fresh.transaction((tx) =>
				fresh.inbox.enqueue(tx, {
					messageId,
					originKey,
					originRefJson: '{"platform":"discord","kind":"dm","conversationId":"owner"}',
					body: "old pending request",
					receivedAt: "2000-01-01T00:00:00.000Z",
				}),
			);
			fresh.transaction((tx) => fresh.inbox.cancelPending(tx, "restart-52", [messageId]));
		} finally {
			fresh.close();
		}

		// A schema-51 database (from the base feature line) re-applies the marker.
		const legacy = new Database(path);
		try {
			legacy.exec("DELETE FROM schema_migrations WHERE version > 51 AND version < 1000");
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get()).toEqual({
				version: 51,
			});
		} finally {
			legacy.close();
		}

		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			// The older received_at would let a base sweeper purge the row; the
			// cancellation receipt retains it and adapter replay cannot recreate context.
			upgraded.sweep();
			expect(upgraded.inbox.messageExists(messageId)).toBe(true);
			upgraded.transaction((tx) =>
				upgraded.inbox.contextRecord(tx, {
					messageId,
					originKey,
					body: "old pending request",
					receivedAt: "2000-01-01T00:00:00.000Z",
				}),
			);
			expect(upgraded.inbox.recentContext(originKey, 10, "1999-01-01T00:00:00.000Z")).toEqual([]);
		} finally {
			upgraded.close();
		}

		const persisted = new Database(path, { readonly: true });
		try {
			// Old binaries read this same maximum before allowing any migrations or work.
			expect(
				persisted.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get(),
			).toEqual({
				version: LATEST_SCHEMA_VERSION,
			});
			expect(LATEST_SCHEMA_VERSION).toBeGreaterThan(51);
		} finally {
			persisted.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

/** Remove broker-authority and v22-v24 schema objects before replaying historical DDL; missing objects are fixture errors. */
function dropBrokerAuthoritySchema(database: Database): void {
	dropFirstmateApprovalSchema(database);
	database.exec("DROP TABLE firstmate_attempts; DROP TABLE firstmate_assignments;");
	for (const table of ["inbound_messages", "lane_jobs", "work_attempt_runtime", "monitor_events", "authored_outputs"])
		for (const action of ["update", "delete"]) database.exec(`DROP TRIGGER ${table}_quarantine_${action}`);
	for (const table of ["broker_owned_bindings", "broker_cutovers", "broker_quarantine", "broker_retired_sessions"])
		for (const action of ["update", "delete"]) database.exec(`DROP TRIGGER ${table}_immutable_${action}`);
	database.exec(
		`DROP TABLE IF EXISTS lane_reports; ALTER TABLE inbound_messages DROP COLUMN source; ALTER TABLE memory_intents DROP COLUMN quarantine_reason; ALTER TABLE memory_intents DROP COLUMN attempts;`,
	);
	for (const table of [
		"broker_authority",
		"broker_owned_bindings",
		"broker_tail_cursors",
		"broker_cutovers",
		"broker_quarantine",
		"broker_retired_sessions",
	])
		database.exec(`DROP TABLE ${table}`);
}

test("migration 50 creates origin-scoped aliases on v49 and preserves them on replay", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-alias-migration-"));
	const path = join(directory, "gateway.db");
	try {
		(await Store.open(path)).close();
		const legacy = new Database(path);
		legacy.exec("DROP TABLE message_id_aliases; DELETE FROM schema_migrations WHERE version >= 50 AND version < 1000");
		legacy.close();
		const upgraded = await Store.open(path);
		try {
			upgraded.transaction((tx) => {
				upgraded.inbox.recordMessageIdAlias(tx, "123", "post/a", "channel/a");
				upgraded.inbox.recordMessageIdAlias(tx, "123", "post/b", "channel/b");
			});
		} finally {
			upgraded.close();
		}
		const partial = new Database(path);
		partial.exec("DELETE FROM schema_migrations WHERE version >= 50 AND version < 1000");
		partial.close();
		const reopened = await Store.open(path);
		try {
			expect(reopened.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(reopened.inbox.lookupMessageIdAlias("123", "channel/a")).toBe("post/a");
			expect(reopened.inbox.lookupMessageIdAlias("123", "channel/b")).toBe("post/b");
		} finally {
			reopened.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("migrates a migration-001 database to the latest schema", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-drill-"));
	const path = join(directory, "gateway.db");
	try {
		const legacy = new Database(path);
		legacy.exec(
			"CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL); CREATE TABLE sessions (origin_key TEXT PRIMARY KEY, gjc_session_id TEXT NOT NULL, created_at TEXT NOT NULL); INSERT INTO schema_migrations VALUES (1, '2026-01-01T00:00:00.000Z')",
		);
		legacy.close();

		const database = await Store.open(path);
		expect(database.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		database.close();

		const migrated = new Database(path, { readonly: true });
		const tables = migrated
			.query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type = 'table'")
			.all()
			.map((row) => row.name);
		for (const table of ["deliveries", "recall_snippets", "meta", "monitors", "monitor_events", "authored_outputs"])
			expect(tables).toContain(table);
		for (const table of ["lane_jobs", "lane_reports", "monitor_failures", "monitor_slots", "dispatch_leases"])
			expect(tables).toContain(table);
		const monitorFailureColumns = new Set(
			migrated
				.query<{ name: string }, []>("PRAGMA table_info(monitor_failures)")
				.all()
				.map((column) => column.name),
		);
		for (const column of ["protocol_reason", "response_byte_length", "response_entry_count"])
			expect(monitorFailureColumns.has(column)).toBe(true);
		expect(
			migrated.query<{ value: string }, []>("SELECT value FROM meta WHERE key = 'instance_id'").get()?.value,
		).toBeString();
		migrated.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a fresh database records first-attempt bind observation coverage at schema 66", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-fresh-schema-66-"));
	const path = join(directory, "gateway.db");
	try {
		const database = await Store.open(path);
		try {
			expect(database.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(LATEST_SCHEMA_VERSION).toBe(75);
			const appliedAt65 = database.core.schemaMigrationAppliedAt(65);
			const appliedAt66 = database.core.schemaMigrationAppliedAt(66);
			expect(appliedAt65).toBeDefined();
			if (appliedAt66 === undefined) throw new Error("schema 66 applied_at missing");
			expect(
				database.monitors.firstAttemptBindSummary("1970-01-01T00:00:00.000Z", "2100-01-01T00:00:00.000Z").coverageStart,
			).toBe(appliedAt66);
			expect(database.inbox.slackMonitorCommandLegacyCutoffMs()).toBe(
				Date.parse(appliedAt65 as string) - HISTORY_RETENTION_MS,
			);
		} finally {
			database.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			expect(
				after
					.query("SELECT version FROM schema_migrations WHERE version >= 64 AND version < 1000 ORDER BY version")
					.values(),
			).toEqual([[64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
			expect(
				after
					.query(
						"SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'monitor_first_attempt_bind_observations'",
					)
					.get(),
			).toBeTruthy();
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("migration 40 preserves existing monitors with unset context roll tokens and persists new budgets", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-context-roll-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "existing-monitor",
			trigger: { kind: "cron", schedule: "0 */6 * * *" },
			eventTypes: ["existing.tick"],
		});
		initial.close();
		const legacy = new Database(path);
		dropFirstmateSchema(legacy);
		legacy.exec(
			"ALTER TABLE monitors DROP COLUMN context_roll_tokens; DELETE FROM schema_migrations WHERE version >= 40",
		);
		legacy.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		const registry = new MonitorRegistry(upgraded);
		expect(registry.get(monitor.monitorId)).toMatchObject({ name: "existing-monitor", contextRollTokens: undefined });
		expect(upgraded.monitors.rows()[0]?.context_roll_tokens).toBeNull();
		registry.update({ monitorId: monitor.monitorId, contextRollTokens: 10_000 });
		upgraded.close();
		const reopened = await Store.open(path);
		expect(new MonitorRegistry(reopened).get(monitor.monitorId)?.contextRollTokens).toBe(10_000);
		reopened.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("migration 40 is idempotent when context roll tokens already exist", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-context-roll-partial-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "partial-monitor",
			trigger: { kind: "cron", schedule: "0 */6 * * *" },
			eventTypes: ["partial.tick"],
			contextRollTokens: 20_000,
		});
		initial.close();
		const partial = new Database(path);
		dropFirstmateSchema(partial);
		partial.exec("DELETE FROM schema_migrations WHERE version >= 40");
		partial.close();
		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(new MonitorRegistry(upgraded).get(monitor.monitorId)?.contextRollTokens).toBe(20_000);
		upgraded.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("migration 38 is idempotent when a partially upgraded database already has thread mutes", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-v38-idempotent-"));
	const path = join(directory, "gateway.db");
	const threadKey = "discord/thread/thread-1/parent=channel-1";
	try {
		const initial = await Store.open(path);
		initial.transaction((tx) => initial.inbox.muteThread(tx, threadKey));
		initial.close();

		const partial = new Database(path);
		dropFirstmateSchema(partial);
		partial.exec("DELETE FROM schema_migrations WHERE version >= 38");
		partial.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(upgraded.inbox.isThreadMuted(threadKey)).toBe(true);
		const verified = new Database(path, { readonly: true });
		expect(
			verified.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM schema_migrations WHERE version = 38").get()?.n,
		).toBe(1);
		verified.close();
		upgraded.close();

		const reopened = await Store.open(path);
		expect(reopened.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(reopened.inbox.isThreadMuted(threadKey)).toBe(true);
		reopened.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("upgrades a deployed lane-jobs schema 10 database to combined schema 12 without losing jobs", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-v10-"));
	const path = join(directory, "gateway.db");
	try {
		const latest = await Store.open(path);
		latest.transaction((tx) =>
			latest.work.putLaneJob(tx, {
				jobId: "lanejob-test",
				laneKey: "work/task/test",
				state: "running",
				createdAt: "2026-08-28T00:00:00.000Z",
				updatedAt: "2026-08-28T00:00:00.000Z",
				lane: { branch: "feat/test", worktreePath: "/tmp/test" },
				json: '{"schemaVersion":1}',
			}),
		);
		latest.close();

		// Recreate the exact pre-monitor-recovery shape: schema 10 already has
		// lane_jobs, while monitor_events still uses the legacy stage contract.
		const v10 = new Database(path);
		dropBrokerAuthoritySchema(v10);
		v10.exec(`
DROP TABLE work_attempt_runtime;
DROP TABLE dispatch_leases;
DROP TABLE monitor_failures;
DROP TABLE monitor_slots;
CREATE TABLE monitor_events_v10 (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('admitted','batched','dispatched','authored','delivered','failed')), batch_id TEXT, updated_at TEXT NOT NULL);
INSERT INTO monitor_events_v10 (event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, updated_at) SELECT event_id, monitor_id, event_type, payload_json, fired_at, CASE WHEN stage IN ('authored_no_delivery','failed_no_retry') THEN 'failed' ELSE stage END, batch_id, updated_at FROM monitor_events;
DROP TABLE monitor_events;
ALTER TABLE monitor_events_v10 RENAME TO monitor_events;
DELETE FROM schema_migrations WHERE version > 10;
`);
		v10.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);

		expect(upgraded.work.laneJobJson("lanejob-test")).toBe('{"schemaVersion":1}');
		const tables = new Set(
			new Database(path, { readonly: true })
				.query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type = 'table'")
				.all()
				.map((row) => row.name),
		);
		for (const table of ["lane_jobs", "lane_reports", "monitor_failures", "monitor_slots", "dispatch_leases"])
			expect(tables.has(table)).toBe(true);
		upgraded.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("upgrades live schema 12 through bootstrap schema 14 without losing current data", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-v12-"));
	const path = join(directory, "gateway.db");
	try {
		const latest = await Store.open(path);
		latest.transaction((tx) =>
			latest.work.putLaneJob(tx, {
				jobId: "lanejob-v12",
				laneKey: "work/task/v12",
				state: "running",
				createdAt: "2026-08-28T00:00:00.000Z",
				updatedAt: "2026-08-28T00:00:00.000Z",
				lane: { branch: "fix/v12", worktreePath: "/tmp/v12" },
				json: '{"schemaVersion":1}',
			}),
		);
		latest.core.metaSet("rebind_budget:discord/channel/c1", '{"used":2,"lifetime":7}');
		latest.transaction((tx) => latest.bindings.bind(tx, "discord/channel/c1", "session-v12"));
		latest.close();

		const v12 = new Database(path);
		dropBrokerAuthoritySchema(v12);
		v12.exec(`
INSERT INTO monitors (monitor_id, name, trigger_json, event_types_json, burst_policy, channel_target_json, enabled, created_at) VALUES ('monitor-v12', 'v12', '{"kind":"cron","schedule":"0 * * * *"}', '["v12.event"]', 'coalesce', NULL, 1, '2026-08-28T00:00:00.000Z');
INSERT INTO monitor_events (event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, dispatch_attempts, updated_at) VALUES ('event-v12', 'monitor-v12', 'v12.event', '{}', '2026-08-28T00:00:00.000Z', 'admitted', NULL, 0, '2026-08-28T00:00:00.000Z');
INSERT INTO monitor_slots (monitor_id, slot_at, created_at, event_id) VALUES ('monitor-v12', '2026-08-28T00:00:00.000Z', '2026-08-28T00:00:00.000Z', 'event-v12');
DROP TABLE conversation_context_state;
DROP TABLE work_attempt_runtime;
DELETE FROM schema_migrations WHERE version > 12;
`);
		v12.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);

		expect(upgraded.work.laneJobJson("lanejob-v12")).toBe('{"schemaVersion":1}');
		expect(upgraded.core.metaGet("rebind_budget:discord/channel/c1")).toBe('{"used":2,"lifetime":7}');
		expect(upgraded.monitors.slotExists("monitor-v12", "2026-08-28T00:00:00.000Z")).toBe(true);
		expect(upgraded.bindings.getSessionBootstrap("missing")).toBeUndefined();
		expect(upgraded.bindings.getSessionRecord("discord/channel/c1")).toEqual({ sessionId: "session-v12", epoch: 0 });
		expect(upgraded.bindings.getSessionBootstrap("discord/channel/c1")).toMatchObject({
			epoch: 0,
			lastBootstrappedEpoch: -1,
			appliedAt: null,
			includedSections: [],
			byteCount: 0,
			truncated: false,
		});
		upgraded.close();

		const preserved = new Database(path, { readonly: true });
		expect(preserved.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM monitors").get()?.n).toBe(1);
		expect(preserved.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM monitor_events").get()?.n).toBe(1);
		preserved.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("upgrades a schema 14 monitors table to 15 without losing existing monitors", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-v14-"));
	const path = join(directory, "gateway.db");
	try {
		const latest = await Store.open(path);
		latest.close();

		// Recreate the deployed schema-14 monitors table: no `instruction` column,
		// one live monitor row.
		const v14 = new Database(path);
		dropBrokerAuthoritySchema(v14);
		v14.exec(`
DROP TABLE work_attempt_runtime;
DROP TABLE monitors;
CREATE TABLE monitors (monitor_id TEXT PRIMARY KEY, name TEXT NOT NULL, trigger_json TEXT NOT NULL, event_types_json TEXT NOT NULL, burst_policy TEXT NOT NULL, channel_target_json TEXT, enabled INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL);
INSERT INTO monitors (monitor_id, name, trigger_json, event_types_json, burst_policy, channel_target_json, enabled, created_at) VALUES ('monitor-v14', 'v14', '{"kind":"cron","schedule":"0 * * * *"}', '["v14.event"]', 'coalesce', NULL, 1, '2026-08-28T00:00:00.000Z');
DELETE FROM schema_migrations WHERE version > 14;
`);
		v14.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);

		const rows = upgraded.monitors.rows();
		expect(rows).toHaveLength(1);
		// The pre-existing monitor survives and reads back with no instruction.
		expect(rows[0]?.monitor_id).toBe("monitor-v14");
		expect(rows[0]?.instruction).toBeNull();
		// Schema 24 (#82): the pre-existing monitor declares no procedure files.
		expect(rows[0]?.procedure_files_json).toBeNull();
		upgraded.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("online backup copy retains a session row", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-backup-drill-"));
	const path = join(directory, "gateway.db");
	const backupPath = join(directory, "gateway-backup.db");
	try {
		const database = await Store.open(path);
		database.transaction((tx) => database.bindings.bind(tx, "loopback/loopback/loopback", "session-1"));
		database.core.writeBackup(backupPath);
		database.close();

		const backup = new Database(backupPath, { readonly: true });
		expect(
			backup
				.query<{ gjc_session_id: string }, []>(
					"SELECT gjc_session_id FROM sessions WHERE origin_key = 'loopback/loopback/loopback'",
				)
				.get(),
		).toEqual({ gjc_session_id: "session-1" });
		backup.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("upgrades a schema 15 database to 16 and keeps a per-conversation model override usable", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gw-migrate-16-"));
	const path = join(directory, "gateway.db");
	const latest = await Store.open(path);
	latest.close();

	// Recreate a deployed schema-15 database: no conversation_model table.
	const v15 = new Database(path);
	dropBrokerAuthoritySchema(v15);
	v15.exec(`
DROP TABLE work_attempt_runtime;
DROP TABLE IF EXISTS conversation_model;
DELETE FROM schema_migrations WHERE version > 15;
`);
	v15.close();

	const upgraded = await Store.open(path);
	expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);

	upgraded.transaction((tx) => upgraded.bindings.modelSet(tx, "discord:c1", { preset: "gpt-heavy" }, "owner"));
	expect(upgraded.bindings.modelGet("discord:c1")?.selection).toEqual({ preset: "gpt-heavy" });
	upgraded.close();
});

test("migration 19 rebuilds a genuine schema-18 batch table as turns: bound/accepted triggers survive with their floor and terminal claims, unsent members return to pending, steers stay attributed, nothing is deleted", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gw-migrate-19-"));
	const path = join(directory, "gateway.db");
	try {
		const latest = await Store.open(path);
		expect(latest.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		latest.close();
		// Rebuild a deployed schema-18 database from its real DDL (v16 base + the
		// v17 ALTERs + the v18 ALTERs), then seed the shapes an upgrade meets.
		const raw = new Database(path);
		dropBrokerAuthoritySchema(raw);
		raw.exec(`
DROP TABLE work_attempt_runtime;
DROP TABLE inbound_messages;
CREATE TABLE inbound_messages (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, body TEXT NOT NULL, engagement_json TEXT, state TEXT NOT NULL CHECK(state IN ('pending','processing','done')), received_at TEXT NOT NULL);
CREATE INDEX inbound_messages_claim ON inbound_messages (origin_key, state, received_at);
ALTER TABLE inbound_messages ADD COLUMN batch_key TEXT;
ALTER TABLE inbound_messages ADD COLUMN batch_role TEXT CHECK(batch_role IS NULL OR batch_role IN ('trigger', 'member', 'steer'));
ALTER TABLE inbound_messages ADD COLUMN batch_epoch INTEGER;
ALTER TABLE inbound_messages ADD COLUMN batch_state TEXT CHECK(batch_state IS NULL OR batch_state IN ('settled', 'accepted', 'done'));
ALTER TABLE inbound_messages ADD COLUMN attributed_op_ref TEXT;
ALTER TABLE inbound_messages ADD COLUMN accepted_at TEXT;
ALTER TABLE inbound_messages ADD COLUMN bound_session_id TEXT;
CREATE UNIQUE INDEX inbound_messages_nonterminal_trigger ON inbound_messages (origin_key, batch_epoch) WHERE batch_role = 'trigger' AND batch_state IN ('settled', 'accepted');
ALTER TABLE inbound_messages ADD COLUMN dispatched_at TEXT;
ALTER TABLE inbound_messages ADD COLUMN terminal_delivery_id TEXT;
DELETE FROM schema_migrations WHERE version > 18;
INSERT INTO inbound_messages (message_id, origin_key, origin_ref_json, body, engagement_json, state, received_at, batch_key, batch_role, batch_epoch, batch_state, attributed_op_ref, accepted_at, bound_session_id, dispatched_at, terminal_delivery_id) VALUES
 ('live-trigger', 'o1', '{}', 'q1', NULL, 'pending', '2026-09-02T00:00:00.000Z', 'b1', 'trigger', 3, 'accepted', 'gw-p-live', '2026-09-02T00:00:02.000Z', 's-live', '2026-09-02T00:00:01.000Z', '{"0":"gw-t-x"}'),
 ('live-member', 'o1', '{}', 'q1b', NULL, 'pending', '2026-09-02T00:00:00.500Z', 'b1', 'member', 3, 'accepted', 'gw-p-live', '2026-09-02T00:00:02.000Z', 's-live', '2026-09-02T00:00:01.000Z', NULL),
 ('live-steer', 'o1', '{}', 'more', NULL, 'done', '2026-09-02T00:00:03.000Z', 'b1', 'steer', 3, 'done', 'gw-p-live', '2026-09-02T00:00:03.500Z', NULL, NULL, NULL),
 ('settled-bound', 'o2', '{}', 'q2', NULL, 'pending', '2026-09-02T00:01:00.000Z', 'b2', 'trigger', 0, 'settled', 'gw-p-sb', NULL, 's-2', '2026-09-02T00:01:00.100Z', NULL),
 ('settled-unbound', 'o3', '{}', 'q3', NULL, 'pending', '2026-09-02T00:02:00.000Z', 'b3', 'trigger', 0, 'settled', 'gw-p-su', NULL, NULL, NULL, NULL),
 ('finished', 'o4', '{}', 'q4', NULL, 'done', '2026-09-02T00:03:00.000Z', 'b4', 'trigger', 1, 'done', 'gw-p-done', '2026-09-02T00:03:01.000Z', 's-4', '2026-09-02T00:03:00.500Z', '{"0":"gw-t-y"}'),
 ('settled-member', 'o2', '{}', 'q2b', NULL, 'pending', '2026-09-02T00:01:00.200Z', 'b2', 'member', 0, 'settled', 'gw-p-sb', NULL, 's-2', '2026-09-02T00:01:00.100Z', NULL),
 ('legacy-processing', 'o5', '{}', 'claimed by the pre-actor path', NULL, 'processing', '2026-09-02T00:04:00.000Z', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
 ('wedged-unbatched', 'o1', '{}', 'stuck behind the wedge for 85 minutes', NULL, 'pending', '2026-09-01T22:00:00.000Z', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
`);
		expect(
			raw.query<{ version: number }, []>("SELECT MAX(version) AS version FROM schema_migrations").get()?.version,
		).toBe(18);
		raw.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);

		const after = new Database(path, { readonly: true });
		const columns = after
			.query<{ name: string }, []>("PRAGMA table_info(inbound_messages)")
			.all()
			.map((column) => column.name);
		const total = after.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM inbound_messages").get()?.n;
		after.close();
		for (const gone of ["batch_key", "batch_role", "batch_epoch", "batch_state", "attributed_op_ref", "accepted_at"])
			expect(columns).not.toContain(gone);
		for (const kept of [
			"turn_role",
			"turn_epoch",
			"turn_state",
			"turn_op_ref",
			"bound_session_id",
			"dispatched_at",
			"terminal_delivery_id",
			"source",
		])
			expect(columns).toContain(kept);
		expect(total).toBe(9);

		// Accepted trigger: turn intact, floor and terminal claim preserved.
		expect(upgraded.inbox.turnRow("gw-p-live")).toMatchObject({
			message_id: "live-trigger",
			state: "pending",
			turn_role: "trigger",
			turn_epoch: 3,
			turn_state: "accepted",
			bound_session_id: "s-live",
			dispatched_at: "2026-09-02T00:00:01.000Z",
			terminal_delivery_id: '{"0":"gw-t-x"}',
		});
		expect(upgraded.inbox.turnDispatchedAt("gw-p-live")).toBe("2026-09-02T00:00:01.000Z");
		expect(upgraded.transaction((tx) => upgraded.inbox.claimTerminal(tx, "gw-p-live", 0, "gw-t-late"))).toBe("gw-t-x");
		// The steer AND the accepted member stay attributed to that turn as done
		// input: both were in the prompt the runtime holds, so neither is ever
		// sent again.
		expect(upgraded.inbox.turnRows("gw-p-live").map((row) => [row.message_id, row.turn_role, row.state])).toEqual([
			["live-trigger", "trigger", "pending"],
			["live-member", "steer", "done"],
			["live-steer", "steer", "done"],
		]);
		expect(upgraded.inbox.pendingOldest("o1")).toMatchObject({ message_id: "wedged-unbatched", turn_state: null });
		expect(upgraded.inbox.pendingCount("o1")).toBe(2);
		// Settled + bound -> bound turn; its never-sent member returns to plain
		// pending (the model never saw it); settled + never bound -> plain pending.
		expect(upgraded.inbox.nonterminalTurns("o2")).toEqual([
			{
				originKey: "o2",
				epoch: 0,
				state: "bound",
				opRef: "gw-p-sb",
				sessionId: "s-2",
				triggerMessageId: "settled-bound",
			},
		]);
		// The settled+bound member rides with its trigger (pending, attributed) and
		// is decided with it: never sent again on its own, never lost.
		expect(upgraded.inbox.pendingOldest("o2")).toBeUndefined();
		expect(
			upgraded.inbox.turnRows("gw-p-sb").map((row) => [row.message_id, row.turn_role, row.state, row.turn_state]),
		).toEqual([
			["settled-bound", "trigger", "pending", "bound"],
			["settled-member", "steer", "pending", "bound"],
		]);
		// Recovery proves the send landed: both become done input together.
		expect(upgraded.transaction((tx) => upgraded.inbox.turnAccept(tx, "gw-p-sb"))).toBe(true);
		expect(upgraded.inbox.turnRows("gw-p-sb").map((row) => [row.message_id, row.state, row.turn_state])).toEqual([
			["settled-bound", "pending", "accepted"],
			["settled-member", "done", "done"],
		]);
		expect(upgraded.transaction((tx) => upgraded.inbox.turnComplete(tx, "gw-p-sb"))).toBe(1);
		expect(upgraded.inbox.pendingCount("o2")).toBe(0);
		// A legacy processing row is pending again, not stranded.
		expect(upgraded.inbox.pendingOldest("o5")).toMatchObject({ message_id: "legacy-processing", state: "pending" });
		expect(upgraded.inbox.nonterminalTurns("o3")).toEqual([]);
		expect(upgraded.inbox.pendingOldest("o3")).toMatchObject({ message_id: "settled-unbound", turn_op_ref: null });
		// A finished turn is history and stays done.
		expect(upgraded.inbox.turnRow("gw-p-done")).toMatchObject({ state: "done", turn_state: "done" });
		expect(upgraded.inbox.nonterminalTurnCount()).toBe(1);
		// The uniqueness the actor relies on survives the rebuild.
		expect(() =>
			upgraded.transaction((tx) =>
				upgraded.inbox.bindTurn(tx, {
					messageId: "wedged-unbatched",
					originKey: "o1",
					epoch: 3,
					opRef: "gw-p-dup",
					sessionId: "s-live",
				}),
			),
		).toThrow("already has a nonterminal turn");
		upgraded.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("upgrades schema 23 to the latest: overlap column, skipped stage, rows and quarantine triggers preserved (issue #83)", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-v23-"));
	const path = join(directory, "gateway.db");
	try {
		(await Store.open(path)).close();
		// Rebuild the deployed v23 shape: no overlap column, no skipped stage/skipped_by.
		const raw = new Database(path);
		dropFirstmateApprovalSchema(raw);
		raw.exec(`
DROP TABLE firstmate_attempts;
DROP TABLE firstmate_assignments;
DROP TABLE monitor_events;
DROP TABLE lane_reports;
ALTER TABLE inbound_messages DROP COLUMN source;
CREATE TABLE monitor_events (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('admitted','batched','dispatched','authored','delivered','authored_no_delivery','failed','failed_no_retry')), batch_id TEXT, dispatch_attempts INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL);
ALTER TABLE monitors DROP COLUMN overlap;
ALTER TABLE monitors DROP COLUMN procedure_files_json;
ALTER TABLE deliveries DROP COLUMN last_error;
INSERT INTO monitors (monitor_id, name, trigger_json, event_types_json, burst_policy, channel_target_json, enabled, created_at) VALUES ('m1', 'watch', '{"kind":"cron","schedule":"*/30 * * * *"}', '["backlog.watch"]', 'serialize', NULL, 1, '2026-09-01T00:00:00.000Z');
INSERT INTO monitor_events (event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, dispatch_attempts, updated_at) VALUES ('e1', 'm1', 'backlog.watch', '{}', '2026-09-01T10:00:00.000Z', 'failed', 'b1', 2, '2026-09-01T11:31:48.000Z');
DELETE FROM schema_migrations WHERE version > 23;
`);
		raw.close();
		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);

		expect(upgraded.monitors.rows()[0]).toMatchObject({ monitor_id: "m1", overlap: "queue" });
		expect(upgraded.monitors.eventRows("m1")[0]).toMatchObject({
			event_id: "e1",
			stage: "failed",
			batch_id: "b1",
			dispatch_attempts: 2,
			skipped_by: null,
		});
		upgraded.transaction((tx) => upgraded.monitors.eventUpdate(tx, "e1", "skipped"));
		upgraded.close();
		const after = new Database(path, { readonly: true });
		const triggers = after
			.query<{ name: string }, []>(
				"SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'monitor_events'",
			)
			.all()
			.map((row) => row.name)
			.sort();
		after.close();
		expect(triggers).toEqual(["monitor_events_quarantine_delete", "monitor_events_quarantine_update"]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a database that recorded migration 25 before the AGENTS.md columns were added heals on open", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-agents-md-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.close();
		// The state every host that applied migration 25 before `agents_md_epoch`
		// and `agents_md_digest` were added to it is in: the version row is
		// recorded, the columns are missing, and no migration below 31 adds them.
		const raw = new Database(path);
		dropFirstmateApprovalSchema(raw);
		raw.exec(
			"DROP TABLE firstmate_attempts; DROP TABLE firstmate_assignments; ALTER TABLE sessions DROP COLUMN agents_md_epoch; ALTER TABLE sessions DROP COLUMN agents_md_digest; DELETE FROM schema_migrations WHERE version > 30;",
		);
		raw.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		upgraded.close();

		const after = new Database(path, { readonly: true });
		const columns = after
			.query<{ name: string }, []>("PRAGMA table_info(sessions)")
			.all()
			.map((column) => column.name);
		after.close();
		expect(columns).toContain("agents_md_epoch");
		expect(columns).toContain("agents_md_digest");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("FirstMate is one fork migration at schema 1001 after upstream's steps", async () => {
	const source = await Bun.file(new URL("../src/store/migrations.ts", import.meta.url)).text();
	const forkSource = await Bun.file(new URL("../src/store/fork-migrations.ts", import.meta.url)).text();
	expect(LATEST_SCHEMA_VERSION).toBe(75);
	expect(FORK_LATEST_SCHEMA_VERSION).toBe(1006);
	expect(source).not.toContain("firstmate_");
	for (const table of [
		"firstmate_assignments",
		"firstmate_attempts",
		"firstmate_abandonments",
		"firstmate_approvals",
		"firstmate_release_intents",
		"firstmate_release_receipts",
	])
		expect(forkSource).toContain(`CREATE TABLE IF NOT EXISTS ${table}`);
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-firstmate-one-migration-"));
	const path = join(directory, "gateway.db");
	try {
		const latest = await Store.open(path);
		expect(latest.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(latest.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		latest.close();
		const after = new Database(path, { readonly: true });
		const added = after
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 1001")
			.all();
		const tables = after
			.query<{ name: string }, []>(
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'firstmate_%' ORDER BY name",
			)
			.all()
			.map((row) => row.name);
		after.close();
		expect(added).toEqual([{ version: 1001 }]);
		expect(tables).toEqual([
			"firstmate_abandonments",
			"firstmate_approvals",
			"firstmate_assignments",
			"firstmate_attempts",
			"firstmate_release_intents",
			"firstmate_release_receipts",
		]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("fork schema 1002 adds images_json when migration 42 was recorded without it", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-images-json-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.close();
		const raw = new Database(path);
		raw.exec("ALTER TABLE inbound_messages DROP COLUMN images_json");
		raw.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(upgraded.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		upgraded.close();

		const after = new Database(path, { readonly: true });
		const columns = after
			.query<{ name: string }, []>("PRAGMA table_info(inbound_messages)")
			.all()
			.map((column) => column.name);
		const recorded = after
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 1002")
			.all();
		after.close();
		expect(columns).toContain("images_json");
		expect(recorded).toEqual([{ version: 1002 }]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("fork schema 1003 rebuilds broker_operations when recorded schema 43 lacks session.close_if_idle", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-close-if-idle-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.close();
		const raw = new Database(path);
		raw.exec(`
			CREATE TABLE broker_operations_old (
				authority_key TEXT NOT NULL,
				operation TEXT NOT NULL CHECK(operation IN ('session.create','turn.prompt','session.close')),
				scope TEXT NOT NULL,
				operation_ref TEXT NOT NULL,
				request_json TEXT NOT NULL,
				state TEXT NOT NULL CHECK(state IN ('pending','complete')),
				result_json TEXT,
				created_at TEXT NOT NULL,
				completed_at TEXT,
				PRIMARY KEY(authority_key, operation, scope),
				CHECK((state = 'complete' AND result_json IS NOT NULL AND completed_at IS NOT NULL) OR (state = 'pending' AND result_json IS NULL AND completed_at IS NULL))
			);
			INSERT INTO broker_operations_old SELECT * FROM broker_operations;
			DROP TABLE broker_operations;
			ALTER TABLE broker_operations_old RENAME TO broker_operations;
		`);
		const recorded = raw
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 43")
			.get();
		expect(recorded?.version).toBe(43);
		expect(
			String(
				raw.query<{ sql: string }, []>("SELECT sql FROM sqlite_master WHERE name = 'broker_operations'").get()?.sql,
			),
		).not.toContain("session.close_if_idle");
		raw.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		upgraded.close();

		const after = new Database(path, { readonly: true });
		const sql = String(
			after.query<{ sql: string }, []>("SELECT sql FROM sqlite_master WHERE name = 'broker_operations'").get()?.sql,
		);
		const heal = after
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 1003")
			.all();
		after.close();
		expect(sql).toContain("session.close_if_idle");
		expect(heal).toEqual([{ version: 1003 }]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("fork schema 1004 adds source_op_ref and fills it only for an attempt's own report", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-report-source-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.close();
		const raw = new Database(path);
		raw.exec("ALTER TABLE lane_reports DROP COLUMN source_op_ref; DELETE FROM schema_migrations WHERE version = 1004");
		const report = (id: string, ref: string) =>
			raw.run(
				"INSERT INTO lane_reports (report_id, parent_name, child_name, child_op_ref, body, root_json, state, claim_seq, created_at, updated_at) VALUES (?, 'parent', 'child', ?, 'body', NULL, 'pending', 0, ?, ?)",
				[id, ref, "2026-12-01T00:00:00.000Z", "2026-12-01T00:00:00.000Z"],
			);
		// One report is an attempt's own outcome; the other is a lane event whose ref names no attempt.
		raw.exec("PRAGMA foreign_keys = OFF");
		const columns = raw
			.query<{ name: string; notnull: number; dflt_value: string | null }, []>(
				"PRAGMA table_info(work_attempt_runtime)",
			)
			.all();
		const names = columns.map((column) => column.name);
		raw.run(
			`INSERT INTO work_attempt_runtime (${names.join(", ")}) VALUES (${names.map(() => "?").join(", ")})`,
			columns.map((column) =>
				column.name === "op_ref" ? "gw-own-attempt" : column.notnull && column.dflt_value === null ? "{}" : null,
			),
		);
		report(`lane-report-${"a".repeat(64)}`, "gw-own-attempt");
		report(`lane-report-${"b".repeat(64)}`, "checks-child-event");
		raw.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		upgraded.close();

		const after = new Database(path, { readonly: true });
		const rows = after
			.query<{ child_op_ref: string; source_op_ref: string | null }, []>(
				"SELECT child_op_ref, source_op_ref FROM lane_reports ORDER BY report_id",
			)
			.all();
		const heal = after
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 1004")
			.all();
		after.close();
		expect(rows).toEqual([
			{ child_op_ref: "gw-own-attempt", source_op_ref: "gw-own-attempt" },
			{ child_op_ref: "checks-child-event", source_op_ref: null },
		]);
		expect(heal).toEqual([{ version: 1004 }]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("fork schema 1005 heals a database that recorded the fork's old schema 44 and 45 without upstream's objects", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-upstream-objects-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.transaction((tx) =>
			current.work.putLaneJob(tx, {
				jobId: "job-1",
				laneKey: "work/task/heal",
				state: "done",
				lane: { branch: "lane/heal", worktreePath: "/tmp/heal" },
				json: JSON.stringify({ jobId: "job-1" }),
				createdAt: "2026-12-01T00:00:00.000Z",
				updatedAt: "2026-12-01T00:00:00.000Z",
			}),
		);
		current.close();
		const legacy = new Database(path);
		// The fork's old 44 and 45 were FirstMate and the images heal: lane_jobs, work_journal
		// and conversation_context kept their pre-upstream shapes while the version rows claim more.
		legacy.exec(`
			CREATE TABLE lane_jobs_old (
				job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL,
				state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','awaiting_checks','stalled','done','aborted')),
				record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
			);
			INSERT INTO lane_jobs_old SELECT * FROM lane_jobs;
			DROP TABLE lane_jobs;
			ALTER TABLE lane_jobs_old RENAME TO lane_jobs;
			CREATE TABLE work_journal_old (
				seq INTEGER PRIMARY KEY AUTOINCREMENT, entity TEXT NOT NULL, entity_key TEXT NOT NULL,
				event_type TEXT NOT NULL, row_json TEXT, recorded_at TEXT NOT NULL
			);
			INSERT INTO work_journal_old SELECT * FROM work_journal;
			DROP TABLE work_journal;
			ALTER TABLE work_journal_old RENAME TO work_journal;
			CREATE TABLE conversation_context_old (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT, author_is_bot INTEGER, body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT);
			INSERT INTO conversation_context_old (message_id, origin_key, author_id, author_name, author_is_bot, body, received_at, consumed_at)
				SELECT message_id, origin_key, author_id, author_name, author_is_bot, body, received_at, consumed_at FROM conversation_context;
			DROP TABLE conversation_context;
			ALTER TABLE conversation_context_old RENAME TO conversation_context;
			DELETE FROM schema_migrations WHERE version = 1005;
		`);
		legacy
			.query(
				"INSERT INTO work_journal (seq, entity, entity_key, event_type, row_json, recorded_at) VALUES (7, 'lane_job', 'job-1', 'lane_job_done', NULL, '2026-12-01T00:00:00.000Z')",
			)
			.run();
		legacy
			.query(
				"INSERT INTO conversation_context (message_id, origin_key, author_is_bot, body, received_at) VALUES ('m-1', 'loopback/loopback/one', 1, 'old', '2026-12-01T00:00:00.000Z')",
			)
			.run();
		legacy.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		upgraded.close();
		const after = new Database(path, { readonly: true });
		const jobs = String(
			after.query<{ sql: string }, []>("SELECT sql FROM sqlite_master WHERE name = 'lane_jobs'").get()?.sql,
		);
		const journal = String(
			after.query<{ sql: string }, []>("SELECT sql FROM sqlite_master WHERE name = 'work_journal'").get()?.sql,
		);
		const keptJob = after.query<{ state: string }, []>("SELECT state FROM lane_jobs WHERE job_id = 'job-1'").get();
		const keptSeq = after.query<{ seq: number }, []>("SELECT seq FROM work_journal WHERE entity_key = 'job-1'").get();
		const context = after
			.query<{ context_row_id: number; message_id: string; author_is_bot: number | null }, []>(
				"SELECT context_row_id, message_id, author_is_bot FROM conversation_context",
			)
			.all();
		const heal = after
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 1005")
			.all();
		after.close();
		expect(jobs).toContain("'disposed'");
		expect(journal).toContain("'lane_job_disposed'");
		expect(keptJob).toEqual({ state: "done" });
		expect(keptSeq?.seq).toBeGreaterThan(0);
		expect(context).toEqual([{ context_row_id: 1, message_id: "m-1", author_is_bot: 1 }]);
		expect(heal).toEqual([{ version: 1005 }]);
		// The rebuilt journal still admits the disposition event upstream added.
		const disposition = await Store.open(path);
		try {
			disposition.transaction((tx) =>
				disposition.work.putLaneJob(tx, {
					jobId: "job-2",
					laneKey: "work/task/disposed",
					state: "disposed",
					lane: { branch: "lane/disposed", worktreePath: "/tmp/disposed" },
					json: JSON.stringify({ jobId: "job-2" }),
					createdAt: "2026-12-01T00:00:00.000Z",
					updatedAt: "2026-12-01T00:00:00.000Z",
				}),
			);
		} finally {
			disposition.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("an existing upstream-67 / fork-1006 database migrates to 75/1006 preserving receipts and backfilling state", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-67-1006-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const parentKey = originKey({ platform: "slack", kind: "channel", conversationId: "C-67-1006" });
		const humanMessageId = "C-67-1006:1700.500";
		const botMessageId = "C-67-1006:1700.501";
		const unknownMessageId = "C-67-1006:1700.502";
		initial.transaction((tx) => {
			for (const [messageId, body, authorId, authorIsBot] of [
				[humanMessageId, "human root", "U-human", undefined],
				[botMessageId, "bot root", "B-bot", true],
			] as const) {
				initial.inbox.enqueue(tx, {
					messageId,
					originKey: parentKey,
					originRefJson: JSON.stringify({ platform: "slack", kind: "channel", conversationId: "C-67-1006" }),
					body,
					engagementJson: JSON.stringify({
						mentioned: true,
						group: true,
						authorId,
						...(authorIsBot ? { authorIsBot: true } : {}),
					}),
				});
			}
			for (const [messageId, body, authorId] of [
				[humanMessageId, "human root", "U-human"],
				[botMessageId, "bot root", "B-bot"],
				[unknownMessageId, "legacy root", "U-legacy"],
			] as const) {
				initial.inbox.contextRecord(tx, {
					messageId,
					originKey: parentKey,
					authorId,
					authorName: authorId,
					body,
				});
			}
		});
		initial.close();

		const legacy = new Database(path);
		const preserved = new Map<number, string>();
		try {
			legacy.exec(`
				ALTER TABLE conversation_context DROP COLUMN author_is_bot;
				ALTER TABLE deliveries DROP COLUMN handed_off;
				DELETE FROM schema_migrations WHERE version >= 68 AND version < 1000;
			`);
			legacy.query("UPDATE schema_migrations SET applied_at = '2026-12-01T00:00:00.000Z' WHERE version = 67").run();
			for (const row of legacy
				.query<{ version: number; applied_at: string }, []>(
					"SELECT version, applied_at FROM schema_migrations WHERE version >= 1000 ORDER BY version",
				)
				.all())
				preserved.set(row.version, row.applied_at);
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get()).toEqual({
				version: 67,
			});
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version >= 1000").get()).toEqual(
				{ version: 1006 },
			);
			const at = "2020-01-01T00:00:00.000Z";
			const insertDelivery = legacy.query(
				"INSERT INTO deliveries (delivery_id, turn_id, origin_key, payload_json, coordinator_origin_key, state, attempts, created_at, updated_at, last_error) VALUES (?, ?, 'loopback/dm/upgrade', '{}', NULL, ?, ?, ?, ?, NULL)",
			);
			const insertJournal = legacy.query(
				"INSERT INTO work_journal (entity, entity_key, event_type, row_json, recorded_at) VALUES ('delivery', ?, ?, ?, ?)",
			);
			insertDelivery.run("never-sent", "turn-never", "pending", 0, at, at);
			insertDelivery.run("inflight", "turn-inflight", "inflight", 1, at, at);
			insertJournal.run("never-sent", "delivery_queued", JSON.stringify({ state: "pending", attempts: 0 }), at);
			insertJournal.run("inflight", "delivery_queued", JSON.stringify({ state: "pending", attempts: 0 }), at);
			insertJournal.run("inflight", "delivery_inflight", JSON.stringify({ state: "inflight", attempts: 0 }), at);
		} finally {
			legacy.close();
		}

		const snapshot = () => {
			const raw = new Database(path, { readonly: true });
			try {
				return raw
					.query<{ version: number; applied_at: string }, []>(
						"SELECT version, applied_at FROM schema_migrations ORDER BY version",
					)
					.all();
			} finally {
				raw.close();
			}
		};
		const first = await Store.open(path);
		try {
			expect(first.schemaVersion).toBe(75);
			expect(first.forkSchemaVersion).toBe(1006);
			expect(first.core.quickCheckDetail()).toBe("ok");
		} finally {
			first.close();
		}
		const afterFirst = snapshot();
		const raw = new Database(path, { readonly: true });
		try {
			const context = raw
				.query<{ message_id: string; author_is_bot: number | null }, []>(
					"SELECT message_id, author_is_bot FROM conversation_context ORDER BY message_id",
				)
				.all();
			expect(context).toEqual([
				{ message_id: humanMessageId, author_is_bot: 0 },
				{ message_id: botMessageId, author_is_bot: 1 },
				{ message_id: unknownMessageId, author_is_bot: null },
			]);
			const handedOff = new Map(
				raw
					.query<{ delivery_id: string; handed_off: number }, []>(
						"SELECT delivery_id, handed_off FROM deliveries ORDER BY delivery_id",
					)
					.all()
					.map((row) => [row.delivery_id, row.handed_off]),
			);
			expect(handedOff).toEqual(
				new Map([
					["inflight", 1],
					["never-sent", 0],
				]),
			);
		} finally {
			raw.close();
		}
		const versions = afterFirst.map((row) => row.version);
		expect(versions.filter((version) => version >= 68 && version <= 75)).toEqual([68, 69, 70, 71, 72, 73, 74, 75]);
		expect(afterFirst.find((row) => row.version === 67)?.applied_at).toBe("2026-12-01T00:00:00.000Z");
		for (const [version, appliedAt] of preserved) {
			expect(afterFirst.find((row) => row.version === version)?.applied_at).toBe(appliedAt);
		}
		const second = await Store.open(path);
		second.close();
		expect(snapshot()).toEqual(afterFirst);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("migration 45 promotes legacy undeliverable reports and no_target holds before retention sweep", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-retained-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const name = "legacy";
		const jobId = `lanejob-${Buffer.from(name, "utf8").toString("hex")}`;
		const holdId = `lane-report-${"e".repeat(64)}`;
		const reportId = `lane-report-${"d".repeat(64)}`;
		const hold = {
			id: holdId,
			sequence: 1,
			opRef: null,
			at: "2026-01-01T00:00:00.000Z",
			state: "awaiting_operator" as const,
			reason: "execution end unproven",
			body: "PRIVATE legacy hold",
			owner: { kind: "lane" as const, name: "parent", rootOriginKey: null },
			execution: "unproven" as const,
			observationActive: false,
			nextAction: "do not replay",
			routing: "no_target" as const,
			routingFailure: "owner_unavailable" as const,
		};
		const record = createLaneJobRecord({
			jobId,
			branch: "work/legacy",
			worktreePath: "/tmp/legacy",
			now: () => new Date("2026-01-01T00:00:00.000Z"),
		});
		const legacyJob = { ...record, schemaVersion: 4, state: "awaiting_operator" as const, holdEvents: [hold] };
		initial.transaction((tx) =>
			initial.work.putLaneJob(tx, {
				...legacyJob,
				laneKey: `work-${name}`,
				json: JSON.stringify(legacyJob),
			}),
		);
		initial.close();

		const raw = new Database(path);
		raw
			.query(
				"INSERT INTO lane_reports (report_id, parent_name, child_name, child_op_ref, body, root_json, state, claim_kind, claim_ref, claim_target_op_ref, claim_seq, hold_reason, consumed_op_ref, created_at, updated_at) VALUES (?, 'parent', ?, 'gw-lanejob-01hq00000000', 'PRIVATE legacy report', NULL, 'undeliverable', NULL, NULL, NULL, 0, NULL, NULL, ?, ?)",
			)
			.run(reportId, name, "2026-01-01T00:00:00.000Z", "2026-01-01T00:00:00.000Z");
		raw.exec("DELETE FROM schema_migrations WHERE version >= 45");
		raw.close();

		const migrated = await Store.open(path);
		try {
			expect(migrated.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			const jobJson = migrated.work.laneJobJson(jobId);
			if (jobJson === undefined) throw new Error("legacy job missing");
			const job = parseLaneJobRecord(jobJson);
			expect(job.schemaVersion).toBe(LANE_JOB_SCHEMA_VERSION);
			expect(job.retainedReports).toEqual(
				expect.arrayContaining([
					expect.objectContaining({
						id: holdId,
						owner: hold.owner,
						reason: "unavailable_root",
						state: "retained",
					}),
					expect.objectContaining({
						id: reportId,
						body: "PRIVATE legacy report",
						reason: "unavailable_root",
						state: "retained",
					}),
				]),
			);
			migrated.sweep(new Date(), 100);
			expect(migrated.work.laneReportGet(reportId)).toBeUndefined();
			const sweptJson = migrated.work.laneJobJson(jobId);
			if (sweptJson === undefined) throw new Error("legacy job missing after sweep");
			expect(parseLaneJobRecord(sweptJson).retainedReports).toHaveLength(2);
		} finally {
			migrated.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a database that recorded fork schema 1001 without the FirstMate tables gets them created once", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-firstmate-gap-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.close();
		const legacy = new Database(path);
		legacy.exec(`
			DROP TABLE firstmate_release_receipts;
			DROP TABLE firstmate_release_intents;
			DROP TABLE firstmate_approvals;
			DROP TABLE firstmate_attempts;
			DROP TABLE firstmate_abandonments;
			DROP TABLE firstmate_assignments;
		`);
		legacy.close();

		for (let reopen = 0; reopen < 2; reopen++) {
			const upgraded = await Store.open(path);
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
			upgraded.close();
		}

		const after = new Database(path, { readonly: true });
		const tables = after
			.query<{ name: string }, []>(
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'firstmate_%' ORDER BY name",
			)
			.all()
			.map((row) => row.name);
		const recorded = after
			.query<{ version: number; count: number }, []>(
				"SELECT version, COUNT(*) AS count FROM schema_migrations WHERE version = 1001 GROUP BY version",
			)
			.all();
		const duplicates = after
			.query<{ count: number }, []>(
				"SELECT COUNT(*) AS count FROM (SELECT version FROM schema_migrations GROUP BY version HAVING COUNT(*) > 1)",
			)
			.get();
		after.close();
		expect(tables).toEqual([
			"firstmate_abandonments",
			"firstmate_approvals",
			"firstmate_assignments",
			"firstmate_attempts",
			"firstmate_release_intents",
			"firstmate_release_receipts",
		]);
		expect(recorded).toEqual([{ version: 1001, count: 1 }]);
		expect(duplicates?.count).toBe(0);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

/** Rewinds a freshly migrated database to the fork's pre-1000 legacy 1-51 history: old fork objects, no upstream 47/48 objects. */
function downgradeToLegacyForkHistory(path: string): Map<number, string> {
	const raw = new Database(path);
	try {
		raw.exec(`
			DROP TABLE monitor_delivery_facts;
			DROP TABLE monitor_fact_reservations;
			DROP TABLE monitor_delivered_facts;
			ALTER TABLE monitors DROP COLUMN change_only_policy;
			ALTER TABLE authored_outputs DROP COLUMN fact_key;
			ALTER TABLE authored_outputs DROP COLUMN revision;
			DELETE FROM schema_migrations WHERE version >= 47;
		`);
		const timestamps = new Map<number, string>();
		for (const version of [47, 48, 49, 50, 51]) {
			const appliedAt = `2026-12-0${version - 40}T00:00:00.000Z`;
			raw.query("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)").run(version, appliedAt);
			timestamps.set(version, appliedAt);
		}
		return timestamps;
	} finally {
		raw.close();
	}
}

function schemaMigrationSnapshot(path: string): { version: number; applied_at: string }[] {
	const raw = new Database(path, { readonly: true });
	try {
		return raw
			.query<{ version: number; applied_at: string }, []>(
				"SELECT version, applied_at FROM schema_migrations ORDER BY version",
			)
			.all();
	} finally {
		raw.close();
	}
}

test("fork schema 1006 heals missing change-only monitor objects and stays idempotent", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-monitor-schema-"));
	const path = join(directory, "gateway.db");
	try {
		const first = await Store.open(path);
		first.close();
		const raw = new Database(path);
		// A database that recorded 47 or 48 under the earlier body has its history but none of
		// the change-only objects upstream moved into the shared idempotent body.
		raw.exec(`
			DROP INDEX monitor_fact_history;
			DROP INDEX monitor_fact_delivery;
			DROP TABLE monitor_delivered_facts;
			DROP TABLE monitor_fact_reservations;
			ALTER TABLE monitors DROP COLUMN change_only_policy;
			DELETE FROM schema_migrations WHERE version = 1006;
			UPDATE schema_migrations SET applied_at = '2026-11-01T00:00:00.000Z' WHERE version = 48;
		`);
		raw.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(upgraded.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		upgraded.close();

		const inspect = (probe: string) => {
			const db = new Database(probe, { readonly: true });
			try {
				const objects = db
					.query<{ type: string; name: string }, []>(
						"SELECT type, name FROM sqlite_master WHERE name IN ('monitor_delivered_facts','monitor_fact_reservations','monitor_fact_history','monitor_fact_delivery') ORDER BY type, name",
					)
					.all();
				const columns = db
					.query<{ name: string }, []>("PRAGMA table_info(monitors)")
					.all()
					.map((row) => row.name);
				const receipts = db
					.query<{ version: number; applied_at: string }, []>(
						"SELECT version, applied_at FROM schema_migrations WHERE version IN (48, 1006) ORDER BY version",
					)
					.all();
				return { objects, columns, receipts };
			} finally {
				db.close();
			}
		};
		expect(inspect(path)).toEqual({
			objects: [
				{ type: "index", name: "monitor_fact_delivery" },
				{ type: "index", name: "monitor_fact_history" },
				{ type: "table", name: "monitor_delivered_facts" },
				{ type: "table", name: "monitor_fact_reservations" },
			],
			columns: expect.arrayContaining(["change_only_policy"]),
			receipts: [
				{ version: 48, applied_at: "2026-11-01T00:00:00.000Z" },
				{ version: 1006, applied_at: expect.any(String) },
			],
		});
		const rowsAfterHeal = schemaMigrationSnapshot(path);

		// A recorded 1006 does not prove its objects: a missing index is created without a new receipt.
		const rawAgain = new Database(path);
		rawAgain.exec("DROP INDEX monitor_fact_history;");
		rawAgain.close();
		const second = await Store.open(path);
		expect(second.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		second.close();
		const healed = inspect(path);
		expect(healed.objects).toContainEqual({ type: "index", name: "monitor_fact_history" });
		expect(healed.columns).toContain("change_only_policy");
		expect(healed.receipts).toEqual([
			{ version: 48, applied_at: "2026-11-01T00:00:00.000Z" },
			{ version: 1006, applied_at: rowsAfterHeal.find((row) => row.version === 1006)!.applied_at },
		]);
		expect(schemaMigrationSnapshot(path)).toEqual(rowsAfterHeal);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("production-shape legacy 1-51 history relabels fork steps to 1001-1005 and runs upstream 47-67 with fork 1006", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-legacy-relabel-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		const timestamps = downgradeToLegacyForkHistory(path);
		const before = new Database(path, { readonly: true });
		expect(
			before.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 47").get(),
		).toEqual({
			version: 47,
		});
		expect(before.query<{ n: number }, []>("SELECT MAX(version) AS n FROM schema_migrations").get()?.n).toBe(51);
		before.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(upgraded.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		upgraded.close();

		const after = new Database(path, { readonly: true });
		const forkRows = after
			.query<{ version: number; applied_at: string }, []>(
				"SELECT version, applied_at FROM schema_migrations WHERE version BETWEEN 1000 AND 1006 ORDER BY version",
			)
			.all();
		const upstreamRows = after
			.query<{ version: number }, []>(
				"SELECT version FROM schema_migrations WHERE version BETWEEN 47 AND 67 ORDER BY version",
			)
			.all()
			.map((row) => row.version);
		const duplicates = after
			.query<{ count: number }, []>(
				"SELECT COUNT(*) AS count FROM (SELECT version FROM schema_migrations GROUP BY version HAVING COUNT(*) > 1)",
			)
			.get();
		const tables = new Set(
			after
				.query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type = 'table'")
				.all()
				.map((row) => row.name),
		);
		const monitorColumns = after
			.query<{ name: string }, []>("PRAGMA table_info(monitors)")
			.all()
			.map((row) => row.name);
		const outputColumns = after
			.query<{ name: string }, []>("PRAGMA table_info(authored_outputs)")
			.all()
			.map((row) => row.name);
		after.close();
		expect(forkRows[0]?.version).toBe(1000);
		for (let index = 0; index < 5; index++)
			expect(forkRows[index + 1]).toEqual({
				version: 1001 + index,
				applied_at: timestamps.get(47 + index)!,
			});
		expect(forkRows[6]?.version).toBe(1006);
		expect(upstreamRows).toEqual([47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 59, 60, 61, 62, 63, 64, 65, 66, 67]);
		expect(duplicates?.count).toBe(0);
		for (const table of ["monitor_delivered_facts", "monitor_fact_reservations", "monitor_delivery_facts"])
			expect(tables.has(table)).toBe(true);
		for (const table of [
			"firstmate_assignments",
			"firstmate_attempts",
			"firstmate_abandonments",
			"firstmate_approvals",
			"firstmate_release_intents",
			"firstmate_release_receipts",
		])
			expect(tables.has(table)).toBe(true);
		expect(monitorColumns).toContain("change_only_policy");
		expect(outputColumns).toContain("fact_key");
		expect(outputColumns).toContain("revision");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a fresh database records upstream 1-75 (except 58), base 1000 and fork 1001-1006 exactly once", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-fresh-fork-range-"));
	const path = join(directory, "gateway.db");
	try {
		const fresh = await Store.open(path);
		expect(fresh.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(fresh.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		fresh.close();
		const rows = schemaMigrationSnapshot(path);
		expect(rows.map((row) => row.version)).toEqual([
			...Array.from({ length: 75 }, (_, index) => index + 1).filter((version) => version !== 58),
			1000,
			1001,
			1002,
			1003,
			1004,
			1005,
			1006,
		]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a second start leaves the schema history and timestamps unchanged", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-second-start-"));
	const path = join(directory, "gateway.db");
	try {
		const first = await Store.open(path);
		first.close();
		const before = schemaMigrationSnapshot(path);
		const second = await Store.open(path);
		expect(second.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(second.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		second.close();
		expect(schemaMigrationSnapshot(path)).toEqual(before);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a crash after the legacy relabel and before upstream 47 resumes without relabeling again", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-relabel-crash-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		const timestamps = downgradeToLegacyForkHistory(path);
		const raw = new Database(path);
		raw.exec("UPDATE schema_migrations SET version = version + 954 WHERE version BETWEEN 47 AND 51");
		raw.query("INSERT INTO schema_migrations(version, applied_at) VALUES (1000, ?)").run("2026-12-10T00:00:00.000Z");
		raw.close();

		const resumed = await Store.open(path);
		expect(resumed.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(resumed.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		resumed.close();

		const after = new Database(path, { readonly: true });
		const base = after
			.query<{ version: number; applied_at: string }, []>(
				"SELECT version, applied_at FROM schema_migrations WHERE version = 1000",
			)
			.get();
		const forkRows = after
			.query<{ version: number; applied_at: string }, []>(
				"SELECT version, applied_at FROM schema_migrations WHERE version BETWEEN 1001 AND 1006 ORDER BY version",
			)
			.all();
		const monitor = after
			.query<{ name: string }, []>(
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'monitor_delivered_facts'",
			)
			.get();
		after.close();
		expect(base).toEqual({ version: 1000, applied_at: "2026-12-10T00:00:00.000Z" });
		expect(forkRows.slice(0, 5)).toEqual(
			[47, 48, 49, 50, 51].map((version) => ({ version: version + 954, applied_at: timestamps.get(version)! })),
		);
		expect(forkRows[5]?.version).toBe(1006);
		expect(monitor).toEqual({ name: "monitor_delivered_facts" });
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("migration 63 promotes schema-62 legacy reports with validated owners and fences rollback", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-63-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const name = "legacy63";
		const jobId = `lanejob-${Buffer.from(name, "utf8").toString("hex")}`;
		const existingId = `lane-report-${"a".repeat(64)}`;
		const legacyId = `lane-report-${"b".repeat(64)}`;
		const invalidId = `lane-report-${"c".repeat(64)}`;
		const at = "2026-01-01T00:00:00.000Z";
		const owner = { kind: "persona" as const, originKey: "discord/dm/legacy63/peer=owner" };
		const record = createLaneJobRecord({
			jobId,
			branch: "work/legacy63",
			worktreePath: "/tmp/legacy63",
			now: () => new Date(at),
		});
		const job = {
			...record,
			state: "awaiting_operator" as const,
			retainedReports: [
				{
					id: existingId,
					opRef: `hold-${"1".repeat(64)}`,
					at,
					body: "PRIVATE existing retained",
					owner: null,
					reason: "missing_parent" as const,
					state: "retained" as const,
				},
			],
		};
		initial.transaction((tx) => {
			initial.work.putLaneJob(tx, {
				...job,
				laneKey: `work-${name}`,
				json: JSON.stringify(job),
			});
			for (const [id, index, body, rowOwner] of [
				[existingId, "1", "row existing body", owner],
				[legacyId, "2", "PRIVATE legacy63", owner],
				[invalidId, "3", "PRIVATE invalid owner", null],
			] as const) {
				initial.work.laneReportInsert(
					tx,
					{
						reportId: id,
						parentName: "parent",
						childName: name,
						childOpRef: `hold-${index.repeat(64)}`,
						sourceOpRef: `hold-${index.repeat(64)}`,
						body,
						root: null,
						...(rowOwner ? { owner: rowOwner } : {}),
					},
					at,
				);
				initial.work.laneReportUndeliverable(tx, id);
			}
		});
		initial.close();

		const raw = new Database(path);
		raw
			.query("UPDATE lane_reports SET owner_json = ? WHERE report_id = ?")
			.run(JSON.stringify({ kind: "persona" }), invalidId);
		raw.query("UPDATE lane_reports SET created_at = ?, updated_at = ?").run(at, at);
		raw.exec("DELETE FROM schema_migrations WHERE version >= 63 AND version < 1000");
		expect(raw.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get()).toEqual({
			version: 62,
		});
		raw.close();

		const migrated = await Store.open(path);
		try {
			expect(migrated.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(LATEST_SCHEMA_VERSION).toBe(75);
			const persistedJson = migrated.work.laneJobJson(jobId);
			if (persistedJson === undefined) throw new Error("migrated job missing");
			const persisted = parseLaneJobRecord(persistedJson);
			expect(persisted.retainedReports).toEqual(
				expect.arrayContaining([
					expect.objectContaining({ id: existingId, owner, body: "PRIVATE existing retained" }),
					expect.objectContaining({ id: legacyId, owner, body: "PRIVATE legacy63", state: "retained" }),
					expect.objectContaining({ id: invalidId, owner: null, body: "PRIVATE invalid owner" }),
				]),
			);
			expect(persisted.retainedReports).toHaveLength(3);
			migrated.sweep(new Date(), 100);
			expect(migrated.work.laneReportGet(existingId)).toBeUndefined();
			expect(migrated.work.laneReportGet(legacyId)).toBeUndefined();
			expect(migrated.work.laneReportGet(invalidId)).toBeUndefined();
			const sweptJson = migrated.work.laneJobJson(jobId);
			if (sweptJson === undefined) throw new Error("migrated job missing after sweep");
			expect(parseLaneJobRecord(sweptJson).retainedReports).toHaveLength(3);
		} finally {
			migrated.close();
		}
		const reopened = await Store.open(path);
		try {
			expect(reopened.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			const reopenedJson = reopened.work.laneJobJson(jobId);
			if (reopenedJson === undefined) throw new Error("reopened job missing");
			expect(parseLaneJobRecord(reopenedJson).retainedReports).toHaveLength(3);
		} finally {
			reopened.close();
		}
		const persisted = new Database(path, { readonly: true });
		try {
			expect(
				persisted.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get(),
			).toEqual({ version: LATEST_SCHEMA_VERSION });
		} finally {
			persisted.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("migrations 46, 47, 56, 61, 62, 63, and 64 are idempotent when a partially upgraded database already has their columns and index (PR #781, #946)", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-migration-monitor-epoch-partial-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		// Start below the monitor migrations without the monitor additions.
		const torn = new Database(path);
		torn.exec(
			"DROP INDEX broker_operations_pending_session_create_scope; DROP INDEX monitor_events_origin_epoch_recent; ALTER TABLE monitor_events DROP COLUMN escalation_epoch; ALTER TABLE monitor_events DROP COLUMN session_origin_key; DELETE FROM schema_migrations WHERE version >= 46;",
		);
		torn.exec(`
			INSERT INTO monitor_events(event_id,monitor_id,event_type,payload_json,fired_at,stage,updated_at) VALUES
				('open','m','tick','{}','1','failed','1'),
				('unknown','m','tick','{}','2','contract_unmet','2'),
				('known','m','tick','{}','3','failed_no_retry','3'),
				('rolled','m','tick','{}','4','failed_no_retry','4');
			INSERT INTO broker_owned_bindings(authority_key,session_id,origin_key,epoch,repo,created_at) VALUES
				('a','first','monitor/eventtype/tick/parent=m',0,'repo','1'),
				('a','later','monitor/eventtype/tick/parent=m',1,'repo','4');
			INSERT INTO monitor_failures(event_id,code,detail,failed_at,session_id) VALUES
				('known','failure','','3','first'), ('rolled','failure','','4','later');
		`);
		torn.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(upgraded.monitors.eventGet("open")?.escalation_epoch).toBeNull();
		expect(upgraded.monitors.eventGet("unknown")?.escalation_epoch).toBeNull();
		expect(upgraded.monitors.eventGet("rolled")?.escalation_epoch).toBeNull();
		expect(upgraded.monitors.eventGet("known")).toMatchObject({
			session_origin_key: "monitor/eventtype/tick/parent=m",
			escalation_epoch: 0,
		});
		expect(upgraded.monitors.pendingExpiredEscalations()).toEqual(["known"]);
		upgraded.monitors.clearExpiredEscalation("known");
		upgraded.close();
		const raw = new Database(path);
		const monitorEventColumns = raw
			.query<{ name: string }, []>("PRAGMA table_info(monitor_events)")
			.all()
			.map((column) => column.name);
		const index = raw
			.query<{ name: string }, []>(
				"SELECT name FROM sqlite_master WHERE type = 'index' AND name IN ('monitor_events_origin_epoch_recent', 'broker_operations_pending_session_create_scope')",
			)
			.all();
		// Force a replay with both columns and indexes already present.
		raw.exec("DELETE FROM schema_migrations WHERE version >= 46");
		raw.close();
		expect(monitorEventColumns).toContain("session_origin_key");
		expect(monitorEventColumns).toContain("escalation_epoch");
		expect(index).toHaveLength(2);

		const reopened = await Store.open(path);
		expect(reopened.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(reopened.monitors.pendingExpiredEscalations()).toEqual([]);
		reopened.close();
		const versions = new Database(path, { readonly: true });
		const recorded = versions
			.query<{ version: number }, []>(
				"SELECT version FROM schema_migrations WHERE version IN (46, 47, 55, 56, 57, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75) ORDER BY version",
			)
			.all();
		versions.close();
		expect(recorded).toEqual([
			{ version: 46 },
			{ version: 47 },
			{ version: 55 },
			{ version: 56 },
			{ version: 57 },
			{ version: 61 },
			{ version: 62 },
			{ version: 63 },
			{ version: 64 },
			{ version: 65 },
			{ version: 66 },
			{ version: 67 },
			{ version: 68 },
			{ version: 69 },
			{ version: 70 },
			{ version: 71 },
			{ version: 72 },
			{ version: 73 },
			{ version: 74 },
			{ version: 75 },
		]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a pure upstream 47/48 history is left intact and fork receipts start at 1001", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-pure-upstream-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		const raw = new Database(path);
		raw.exec(`
			DELETE FROM schema_migrations WHERE version >= 1000;
			DROP TABLE firstmate_release_receipts;
			DROP TABLE firstmate_release_intents;
			DROP TABLE firstmate_approvals;
			DROP TABLE firstmate_attempts;
			DROP TABLE firstmate_abandonments;
			DROP TABLE firstmate_assignments;
			UPDATE schema_migrations SET applied_at = '2026-11-07T00:00:00.000Z' WHERE version = 47;
			UPDATE schema_migrations SET applied_at = '2026-11-08T00:00:00.000Z' WHERE version = 48;
		`);
		raw.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(upgraded.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		upgraded.close();

		const after = new Database(path, { readonly: true });
		const upstreamRows = after
			.query<{ version: number; applied_at: string }, []>(
				"SELECT version, applied_at FROM schema_migrations WHERE version BETWEEN 47 AND 48 ORDER BY version",
			)
			.all();
		const forkRows = after
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version >= 1000 ORDER BY version")
			.all()
			.map((row) => row.version);
		const firstmate = after
			.query<{ name: string }, []>(
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'firstmate_assignments'",
			)
			.get();
		after.close();
		expect(upstreamRows).toEqual([
			{ version: 47, applied_at: "2026-11-07T00:00:00.000Z" },
			{ version: 48, applied_at: "2026-11-08T00:00:00.000Z" },
		]);
		expect(forkRows).toEqual([1000, 1001, 1002, 1003, 1004, 1005, 1006]);
		expect(firstmate).toEqual({ name: "firstmate_assignments" });
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("ambiguous histories with rows in 47-51 and no fork receipts are refused before writing", async () => {
	const shapes: readonly { name: string; mutate: (path: string) => void }[] = [
		{
			name: "partial-fork-with-upstream-objects",
			mutate: (path) => {
				const raw = new Database(path);
				try {
					raw.exec(
						"DELETE FROM schema_migrations WHERE version >= 1000; DELETE FROM schema_migrations WHERE version = 48;",
					);
				} finally {
					raw.close();
				}
			},
		},
		{
			name: "legacy-rows-with-monitor-objects",
			mutate: (path) => {
				downgradeToLegacyForkHistory(path);
				const mixed = new Database(path);
				try {
					mixed.exec("CREATE TABLE monitor_delivered_facts (monitor_id TEXT NOT NULL)");
				} finally {
					mixed.close();
				}
			},
		},
	];
	for (const shape of shapes) {
		const directory = await mkdtemp(join(tmpdir(), `gajaeway-drill-ambiguous-${shape.name}-`));
		const path = join(directory, "gateway.db");
		try {
			const initial = await Store.open(path);
			initial.close();
			shape.mutate(path);
			const before = schemaMigrationSnapshot(path);
			await expect(Store.open(path)).rejects.toMatchObject({ code: "ambiguous_schema" });
			expect(schemaMigrationSnapshot(path)).toEqual(before);
			expect(before.some((row) => row.version >= 1000)).toBe(false);
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	}
});

test("a newer fork schema ceiling is refused before any repair or relabel writes", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-newer-fork-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		const raw = new Database(path);
		raw.exec("ALTER TABLE inbound_messages DROP COLUMN images_json");
		raw.query("INSERT INTO schema_migrations(version, applied_at) VALUES (1007, ?)").run("2026-12-12T00:00:00.000Z");
		raw.close();
		const before = schemaMigrationSnapshot(path);
		await expect(Store.open(path)).rejects.toMatchObject({ code: "newer_schema" });
		expect(schemaMigrationSnapshot(path)).toEqual(before);
		const after = new Database(path, { readonly: true });
		const columns = after
			.query<{ name: string }, []>("PRAGMA table_info(inbound_messages)")
			.all()
			.map((row) => row.name);
		after.close();
		expect(columns).not.toContain("images_json");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a recognized legacy 51 backup stays restorable without mutating the backup", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-legacy-backup-"));
	try {
		const backupPath = join(directory, "legacy-51.db");
		const source = await Store.open(backupPath);
		source.close();
		downgradeToLegacyForkHistory(backupPath);
		const backupBytes = await readFile(backupPath);
		const home = join(directory, "home");
		await mkdir(home);
		const live = await Store.open(join(home, "gateway.db"));
		live.close();
		const originalLog = console.log;
		const originalError = console.error;
		console.log = () => {};
		console.error = () => {};
		let code: number;
		try {
			code = await runRestore(backupPath, { home });
		} finally {
			console.log = originalLog;
			console.error = originalError;
		}
		expect(code).toBe(0);
		expect(await readFile(backupPath)).toEqual(backupBytes);
		const restored = new Database(join(home, "gateway.db"), { readonly: true });
		const legacyRows = restored
			.query<{ version: number }, []>(
				"SELECT version FROM schema_migrations WHERE version BETWEEN 47 AND 51 ORDER BY version",
			)
			.all()
			.map((row) => row.version);
		const forkRows = restored
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version >= 1000")
			.all();
		const backupCheck = new Database(backupPath, { readonly: true });
		const backupForkRows = backupCheck
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version >= 1000")
			.all();
		backupCheck.close();
		restored.close();
		expect(legacyRows).toEqual([47, 48, 49, 50, 51]);
		expect(forkRows).toEqual([]);
		expect(backupForkRows).toEqual([]);
		const migrated = await Store.open(join(home, "gateway.db"));
		expect(migrated.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(migrated.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		migrated.close();
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
test("a publication-only schema-47 database upgrades through the merged change-only schema", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v47-collision-"));
	const path = join(directory, "gateway.db");
	try {
		const fresh = await Store.open(path);
		fresh.close();
		const raw = new Database(path);
		try {
			raw.exec(
				"DROP TABLE monitor_delivery_facts; DROP TABLE monitor_fact_reservations; DROP TABLE monitor_delivered_facts; ALTER TABLE monitors DROP COLUMN change_only_policy; ALTER TABLE authored_outputs DROP COLUMN fact_key; ALTER TABLE authored_outputs DROP COLUMN revision; DELETE FROM schema_migrations WHERE version > 47 AND version < 1000;",
			);
		} finally {
			raw.close();
		}
		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		upgraded.close();
		const after = new Database(path, { readonly: true });
		try {
			for (const column of ["publication_json", "change_only_policy"]) {
				expect(after.query("SELECT 1 FROM pragma_table_info('monitors') WHERE name = ?").get(column)).toBeTruthy();
			}
			expect(
				after
					.query(
						"SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('monitor_delivered_facts', 'monitor_delivery_facts', 'monitor_fact_reservations') ORDER BY name",
					)
					.all(),
			).toEqual([
				{ name: "monitor_delivered_facts" },
				{ name: "monitor_delivery_facts" },
				{ name: "monitor_fact_reservations" },
			]);
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a real e11bf9d89 database with schema 48 and fork 1005 upgrades to 75/1006 with the fresh schema shape and preserves rows", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-schema48-to-56-"));
	const freshPath = join(directory, "fresh.db");
	const oldPath = join(directory, "old.db");
	const schemaShape = (path: string) => {
		const canonicalSql = (sql: string | null): string | null => {
			if (sql === null) return null;
			const normalized = sql.replace(/\s+/g, " ").trim().replace(/;$/, "");
			if (!normalized.startsWith("CREATE TABLE ")) return normalized;
			const open = normalized.indexOf("(");
			const close = normalized.lastIndexOf(")");
			if (open < 0 || close < open) return normalized;
			const parts: string[] = [];
			let start = open + 1;
			let depth = 0;
			let quote: string | undefined;
			for (let index = open + 1; index < close; index++) {
				const character = normalized[index]!;
				if (quote !== undefined) {
					if (character === quote) {
						if (normalized[index + 1] === quote) index++;
						else quote = undefined;
					}
				} else if (character === "'" || character === '"' || character === "`") quote = character;
				else if (character === "(") depth++;
				else if (character === ")") depth--;
				else if (character === "," && depth === 0) {
					parts.push(normalized.slice(start, index).trim());
					start = index + 1;
				}
			}
			parts.push(normalized.slice(start, close).trim());
			return `${normalized.slice(0, open + 1)}${parts.sort().join(", ")}${normalized.slice(close)}`;
		};
		const raw = new Database(path, { readonly: true });
		try {
			const objects = raw
				.query<{ type: string; name: string; tbl_name: string; sql: string | null }, []>(
					"SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' AND tbl_name <> 'schema_migrations' ORDER BY type, name, tbl_name",
				)
				.all()
				.map((object) => ({
					...object,
					// Older migration bodies differ only in SQL whitespace, trailing semicolons and column order.
					sql: canonicalSql(object.sql),
				}));
			const tables = raw
				.query<{ name: string }, []>(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name <> 'schema_migrations' ORDER BY name",
				)
				.all()
				.map((row) => row.name);
			const columns = Object.fromEntries(
				tables.map((table) => [
					table,
					raw
						.query<
							{ cid: number; name: string; type: string; notnull: number; dflt_value: string | null; pk: number },
							[]
						>(`PRAGMA table_info(${table})`)
						.all()
						.sort((left, right) => left.name.localeCompare(right.name))
						.map(({ name, type, notnull, dflt_value, pk }) => ({ name, type, notnull, dflt_value, pk })),
				]),
			);
			const indexes = Object.fromEntries(
				tables.map((table) => [
					table,
					raw
						.query<{ name: string; unique: number; origin: string; partial: number }, []>(`PRAGMA index_list(${table})`)
						.all()
						.sort((left, right) => left.name.localeCompare(right.name)),
				]),
			);
			return { objects, columns, indexes };
		} finally {
			raw.close();
		}
	};
	try {
		const fresh = await Store.open(freshPath);
		fresh.close();
		const fixture = await readFile(new URL("./fixtures/fork-e11bf9d89-schema.sql", import.meta.url), "utf8");
		const raw = new Database(oldPath);
		raw.exec(fixture);
		raw.exec(`
			INSERT INTO monitors (monitor_id, name, trigger_json, event_types_json, burst_policy, channel_target_json, enabled, created_at)
				VALUES ('m-upgrade', 'kept monitor', '{}', '[]', '{}', NULL, 1, '2026-01-01T00:00:00.000Z');
			INSERT INTO monitor_events (event_id, monitor_id, event_type, payload_json, fired_at, stage, batch_id, updated_at)
				VALUES ('e-upgrade', 'm-upgrade', 'poll', '{}', '2026-01-02T00:00:00.000Z', 'admitted', NULL, '2026-01-02T00:00:00.000Z');
		`);
		const beforeRows = raw
			.query<{ version: number; applied_at: string }, []>(
				"SELECT version, applied_at FROM schema_migrations ORDER BY version",
			)
			.all();
		const oldTimes = new Map(beforeRows.map((row) => [row.version, row.applied_at]));
		expect(raw.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get()).toEqual({
			version: 48,
		});
		expect(raw.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version >= 1000").get()).toEqual({
			version: 1005,
		});
		expect(
			raw
				.query(
					"SELECT COUNT(*) AS count FROM sqlite_master WHERE name IN ('work_queue','work_queue_limit','message_id_aliases')",
				)
				.get(),
		).toEqual({
			count: 0,
		});
		raw.close();

		const upgraded = await Store.open(oldPath);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(upgraded.forkSchemaVersion).toBe(FORK_LATEST_SCHEMA_VERSION);
		upgraded.close();

		const after = new Database(oldPath, { readonly: true });
		const migratedRows = after
			.query<{ version: number; applied_at: string }, []>(
				"SELECT version, applied_at FROM schema_migrations ORDER BY version",
			)
			.all();
		const preserved = new Map(migratedRows.map((row) => [row.version, row.applied_at]));
		for (const [version, time] of oldTimes) expect(preserved.get(version)).toBe(time);
		expect(migratedRows.filter((row) => !oldTimes.has(row.version)).map((row) => row.version)).toEqual([
			49, 50, 51, 52, 53, 54, 55, 56, 57, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 1006,
		]);
		expect(after.query("SELECT name FROM monitors WHERE monitor_id = 'm-upgrade'").get()).toEqual({
			name: "kept monitor",
		});
		expect(after.query("SELECT event_id FROM monitor_events WHERE event_id = 'e-upgrade'").get()).toEqual({
			event_id: "e-upgrade",
		});
		after.close();

		expect(schemaShape(oldPath)).toEqual(schemaShape(freshPath));

		const shapeAfterFirst = schemaShape(oldPath);
		const rowsAfterFirst = schemaMigrationSnapshot(oldPath);
		const second = await Store.open(oldPath);
		second.close();
		expect(schemaShape(oldPath)).toEqual(shapeAfterFirst);
		expect(schemaMigrationSnapshot(oldPath)).toEqual(rowsAfterFirst);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a monitor-only schema-55 database heals recall dedupe on upgrade to schema 61", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v55-collision-"));
	const path = join(directory, "gateway.db");
	try {
		const fresh = await Store.open(path);
		fresh.close();
		const raw = new Database(path);
		try {
			raw.exec(
				"DROP INDEX recall_snippets_dedupe_key; ALTER TABLE recall_snippets DROP COLUMN dedupe_key; DELETE FROM schema_migrations WHERE version >= 56 AND version < 1000;",
			);
		} finally {
			raw.close();
		}
		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		upgraded.close();
		const after = new Database(path, { readonly: true });
		try {
			expect(
				after.query("SELECT 1 FROM pragma_table_info('recall_snippets') WHERE name = 'dedupe_key'").get(),
			).toBeTruthy();
			expect(
				after.query("SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'recall_snippets_dedupe_key'").get(),
			).toBeTruthy();
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a dev-56 database upgrades to the latest schema with retry budget generation columns and lane report owner_json and no synthetic 58 row", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v56-owner-json-"));
	const path = join(directory, "gateway.db");
	try {
		const fresh = await Store.open(path);
		fresh.close();
		const raw = new Database(path);
		try {
			raw.exec(
				"ALTER TABLE monitor_events DROP COLUMN retry_budget_generation; ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation; ALTER TABLE lane_reports DROP COLUMN owner_json; DELETE FROM schema_migrations WHERE version > 56 AND version < 1000;",
			);
			expect(
				raw.query<{ v: number }, []>("SELECT MAX(version) AS v FROM schema_migrations WHERE version < 1000").get()?.v,
			).toBe(56);
		} finally {
			raw.close();
		}
		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(LATEST_SCHEMA_VERSION).toBe(75);
		upgraded.close();
		const after = new Database(path, { readonly: true });
		try {
			for (const table of ["monitor_events", "monitor_failures"]) {
				expect(
					after.query(`SELECT 1 FROM pragma_table_info('${table}') WHERE name = 'retry_budget_generation'`).get(),
				).toBeTruthy();
			}
			expect(
				after.query("SELECT 1 FROM pragma_table_info('lane_reports') WHERE name = 'owner_json'").get(),
			).toBeTruthy();
			expect(
				after
					.query("SELECT version FROM schema_migrations WHERE version >= 56 AND version < 1000 ORDER BY version")
					.values(),
			).toEqual([
				[56],
				[57],
				[59],
				[60],
				[61],
				[62],
				[63],
				[64],
				[65],
				[66],
				[67],
				[68],
				[69],
				[70],
				[71],
				[72],
				[73],
				[74],
				[75],
			]);
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a schema-62 database applies retry budget generation columns and legacy shutdown attribution on upgrade to the latest schema", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v62-retry-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "schema-62-retry",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["schema62.tick"],
		});
		const eventId = crypto.randomUUID();
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "schema62.tick",
				payloadJson: "{}",
				firedAt: "2026-01-01T00:00:00.000Z",
			});
			initial.monitors.eventIncrementAttempts(tx, eventId);
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(tx, eventId, "gateway_shutdown", "pre-upgrade shutdown");
		});
		initial.close();
		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DROP TABLE monitor_first_attempt_bind_observations;
				DELETE FROM schema_migrations WHERE version > 62 AND version < 1000;
			`);
			expect(
				legacy.query<{ v: number }, []>("SELECT MAX(version) AS v FROM schema_migrations WHERE version < 1000").get()
					?.v,
			).toBe(62);
		} finally {
			legacy.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(LATEST_SCHEMA_VERSION).toBe(75);
			// The new monitor queries reference retry_budget_generation and must work
			// immediately after a schema-62 upgrade.
			expect(upgraded.monitors.eventGet(eventId)).toBeDefined();
			expect(upgraded.transaction((tx) => upgraded.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(
				true,
			);
		} finally {
			upgraded.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			expect(after.query("SELECT retry_budget_generation FROM monitor_events WHERE event_id = ?").get(eventId)).toEqual(
				{ retry_budget_generation: 0 },
			);
			expect(
				after.query("SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?").get(eventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(
				after
					.query(
						"SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'monitor_first_attempt_bind_observations'",
					)
					.get(),
			).toBeTruthy();
			expect(
				after
					.query("SELECT version FROM schema_migrations WHERE version >= 62 AND version < 1000 ORDER BY version")
					.values(),
			).toEqual([[62], [63], [64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a schema-63 database keeps a base-shaped shutdown duplicate consumed and unrefunded on upgrade to the latest schema", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v63-shutdown-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "schema-63-shutdown",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["schema63.tick"],
		});
		const eventId = crypto.randomUUID();
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "schema63.tick",
				payloadJson: "{}",
				firedAt: "2026-01-01T00:00:00.000Z",
			});
			initial.monitors.eventIncrementAttempts(tx, eventId);
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(
				tx,
				eventId,
				"authoring_context_exhausted",
				`dispatch phase failed (authoring_context_exhausted): empty authoring response ${JSON.stringify({ attempt: 1 })}`,
			);
			initial.monitors.failureRecord(
				tx,
				eventId,
				"gateway_shutdown",
				`dispatch interrupted by gateway shutdown (gateway_shutdown): compaction in flight ${JSON.stringify({ attempt: 1 })}`,
			);
		});
		initial.close();
		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DROP TABLE monitor_first_attempt_bind_observations;
				DELETE FROM schema_migrations WHERE version > 63 AND version < 1000;
			`);
			expect(
				legacy.query<{ v: number }, []>("SELECT MAX(version) AS v FROM schema_migrations WHERE version < 1000").get()
					?.v,
			).toBe(63);
		} finally {
			legacy.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.monitors.eventDispatchAttempts(eventId)).toBe(1);
			expect(upgraded.transaction((tx) => upgraded.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(
				false,
			);
			expect(upgraded.monitors.eventDispatchAttempts(eventId)).toBe(1);
		} finally {
			upgraded.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			const generations = after
				.query<{ retry_budget_generation: number | null }, [string]>(
					"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ? ORDER BY id",
				)
				.all(eventId);
			expect(generations.map((row) => row.retry_budget_generation)).toEqual([null, 0]);
			expect(
				after
					.query("SELECT version FROM schema_migrations WHERE version >= 63 AND version < 1000 ORDER BY version")
					.values(),
			).toEqual([[63], [64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a schema-63 database applies retry budget provenance at schema 64 before first-attempt bind observations at schema 66", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v63-retry-budget-66-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "schema-63-retry",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["schema63.tick"],
		});
		const eventId = `evt-${crypto.randomUUID()}`;
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "schema63.tick",
				payloadJson: "{}",
				firedAt: "2026-01-01T00:00:00.000Z",
			});
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(tx, eventId, "gateway_shutdown", "pre-upgrade shutdown");
		});
		initial.close();
		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DROP TABLE monitor_first_attempt_bind_observations;
				DELETE FROM schema_migrations WHERE version > 63 AND version < 1000;
			`);
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get()).toEqual({
				version: 63,
			});
		} finally {
			legacy.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			// Runtime monitor queries reference retry_budget_generation immediately.
			expect(upgraded.monitors.eventGet(eventId)).toBeDefined();
		} finally {
			upgraded.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			expect(after.query("SELECT retry_budget_generation FROM monitor_events WHERE event_id = ?").get(eventId)).toEqual(
				{ retry_budget_generation: 0 },
			);
			expect(
				after.query("SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?").get(eventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(
				after
					.query(
						"SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'monitor_first_attempt_bind_observations'",
					)
					.get(),
			).toBeTruthy();
			expect(
				after
					.query("SELECT version FROM schema_migrations WHERE version >= 62 AND version < 1000 ORDER BY version")
					.values(),
			).toEqual([[62], [63], [64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a dev schema-65 database applies first-attempt bind observations at schema 66 and repairs the skipped retry-budget migration", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-dev65-to-66-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "schema-65-retry-repair",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["schema65.tick"],
		});
		const eventId = `evt-${crypto.randomUUID()}`;
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "schema65.tick",
				payloadJson: "{}",
				firedAt: "2026-01-01T00:00:00.000Z",
			});
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(tx, eventId, "gateway_shutdown", "pre-repair shutdown");
		});
		initial.close();
		const legacy = new Database(path);
		const appliedAt65 = "2000-01-01T00:00:00.000Z";
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DROP TABLE monitor_first_attempt_bind_observations;
				DELETE FROM schema_migrations WHERE version IN (64, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75);
			`);
			legacy.query("UPDATE schema_migrations SET applied_at = ? WHERE version = 65").run(appliedAt65);
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get()).toEqual({
				version: 65,
			});
		} finally {
			legacy.close();
		}
		const applied66Values: string[] = [];
		for (let reopen = 0; reopen < 2; reopen++) {
			const repaired = await Store.open(path);
			try {
				expect(repaired.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
				expect(repaired.monitors.eventGet(eventId)).toBeDefined();
				const appliedAt66 = repaired.core.schemaMigrationAppliedAt(66);
				if (appliedAt66 === undefined) throw new Error("schema 66 applied_at missing");
				expect(appliedAt66).not.toBe(appliedAt65);
				expect(repaired.core.schemaMigrationAppliedAt(65)).toBe(appliedAt65);
				expect(
					repaired.monitors.firstAttemptBindSummary("1970-01-01T00:00:00.000Z", "2100-01-01T00:00:00.000Z")
						.coverageStart,
				).toBe(appliedAt66);
				applied66Values.push(appliedAt66 as string);
			} finally {
				repaired.close();
			}
		}
		expect(applied66Values[1]).toBe(applied66Values[0]);
		const after = new Database(path, { readonly: true });
		try {
			expect(after.query("SELECT retry_budget_generation FROM monitor_events WHERE event_id = ?").get(eventId)).toEqual(
				{ retry_budget_generation: 0 },
			);
			expect(
				after.query("SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?").get(eventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(after.query("SELECT applied_at FROM schema_migrations WHERE version = 65").get()).toEqual({
				applied_at: appliedAt65,
			});
			expect(after.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 65").get()).toEqual({
				count: 1,
			});
			expect(after.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 66").get()).toEqual({
				count: 1,
			});
			expect(after.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 67").get()).toEqual({
				count: 1,
			});
			expect(after.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 68").get()).toEqual({
				count: 1,
			});
			expect(after.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 69").get()).toEqual({
				count: 1,
			});
			expect(
				after
					.query(
						"SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'monitor_first_attempt_bind_observations'",
					)
					.get(),
			).toBeTruthy();
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a schema-67 database without conversation-context bot provenance upgrades to schema 70 idempotently", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v67-to-68-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		const legacy = new Database(path);
		const appliedAt67 = "2000-01-01T00:00:00.000Z";
		try {
			legacy.exec(`
				ALTER TABLE conversation_context DROP COLUMN author_is_bot;
				DELETE FROM schema_migrations WHERE version >= 68;
				DROP TABLE firstmate_release_receipts;
				DROP TABLE firstmate_release_intents;
				DROP TABLE firstmate_approvals;
				DROP TABLE firstmate_attempts;
				DROP TABLE firstmate_abandonments;
				DROP TABLE firstmate_assignments;
			`);
			legacy.query("UPDATE schema_migrations SET applied_at = ? WHERE version = 67").run(appliedAt67);
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({ version: 67 });
			expect(
				legacy
					.query<{ name: string }, []>("PRAGMA table_info(conversation_context)")
					.all()
					.some((column) => column.name === "author_is_bot"),
			).toBe(false);
		} finally {
			legacy.close();
		}
		const appliedAt68Values: string[] = [];
		for (let reopen = 0; reopen < 2; reopen++) {
			const upgraded = await Store.open(path);
			try {
				expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
				const appliedAt68 = upgraded.core.schemaMigrationAppliedAt(68);
				if (appliedAt68 === undefined) throw new Error("schema 68 applied_at missing");
				appliedAt68Values.push(appliedAt68 as string);
				expect(upgraded.core.schemaMigrationAppliedAt(67)).toBe(appliedAt67);
			} finally {
				upgraded.close();
			}
		}
		expect(appliedAt68Values).toHaveLength(2);
		expect(appliedAt68Values[0]).toBe(appliedAt68Values[1]);
		const after = new Database(path, { readonly: true });
		try {
			expect(
				after
					.query<{ name: string }, []>("PRAGMA table_info(conversation_context)")
					.all()
					.some((column) => column.name === "author_is_bot"),
			).toBe(true);
			expect(after.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 68").get()).toEqual({
				count: 1,
			});
			expect(after.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 69").get()).toEqual({
				count: 1,
			});
			expect(after.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 70").get()).toEqual({
				count: 1,
			});
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema-69 migration preserves legacy handoff history through requeue and journal replay", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v68-handoff-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		const legacy = new Database(path);
		try {
			const appliedAt68 = "2000-01-01T00:00:00.000Z";
			legacy.exec(`
				ALTER TABLE deliveries DROP COLUMN handed_off;
				DELETE FROM schema_migrations WHERE version >= 69;
				DROP TABLE firstmate_release_receipts;
				DROP TABLE firstmate_release_intents;
				DROP TABLE firstmate_approvals;
				DROP TABLE firstmate_attempts;
				DROP TABLE firstmate_abandonments;
				DROP TABLE firstmate_assignments;
			`);
			legacy.query("UPDATE schema_migrations SET applied_at = ? WHERE version = 68").run(appliedAt68);
			const at = "2020-01-01T00:00:00.000Z";
			const insertDelivery = legacy.query(
				"INSERT INTO deliveries (delivery_id, turn_id, origin_key, payload_json, coordinator_origin_key, state, attempts, created_at, updated_at, last_error) VALUES (?, ?, 'loopback/dm/migration', '{}', NULL, 'pending', 0, ?, ?, NULL)",
			);
			const insertJournal = legacy.query(
				"INSERT INTO work_journal (entity, entity_key, event_type, row_json, recorded_at) VALUES ('delivery', ?, ?, ?, ?)",
			);
			const snapshot = (deliveryId: string, state: string, attempts: number) =>
				JSON.stringify({
					delivery_id: deliveryId,
					turn_id: `turn-${deliveryId}`,
					origin_key: "loopback/dm/migration",
					payload_json: "{}",
					coordinator_origin_key: null,
					state,
					attempts,
					created_at: at,
					updated_at: at,
					last_error: null,
				});
			for (const id of ["requeued", "never", "unproven"]) insertDelivery.run(id, `turn-${id}`, at, at);
			insertJournal.run("requeued", "delivery_queued", snapshot("requeued", "pending", 0), at);
			insertJournal.run("requeued", "delivery_inflight", snapshot("requeued", "inflight", 0), at);
			insertJournal.run("requeued", "delivery_failed", snapshot("requeued", "failed_ambiguous", 1), at);
			insertJournal.run("requeued", "delivery_requeued", snapshot("requeued", "pending", 0), at);
			insertJournal.run("never", "delivery_queued", snapshot("never", "pending", 0), at);
			insertJournal.run("unproven", "baseline", snapshot("unproven", "pending", 0), at);
		} finally {
			legacy.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			const handoff = () => new Map(upgraded.outbox.projectionRows().map((row) => [row.delivery_id, row.handed_off]));
			expect(handoff()).toEqual(
				new Map([
					["requeued", 1],
					["never", 0],
					["unproven", 1],
				]),
			);
			const raw = new Database(path);
			try {
				raw.exec("DELETE FROM deliveries");
			} finally {
				raw.close();
			}
			expect(upgraded.replayJournal()).toMatchObject({ deliveries: 3 });
			expect(handoff()).toEqual(
				new Map([
					["requeued", 1],
					["never", 0],
					["unproven", 1],
				]),
			);
		} finally {
			upgraded.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema-68 migration backfills legacy context provenance only from matching platform inbound rows", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v67-context-backfill-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const parentKey = originKey({ platform: "slack", kind: "channel", conversationId: "C-legacy" });
		const humanMessageId = "C-legacy:1700.500";
		const botMessageId = "C-legacy:1700.501";
		const unknownMessageId = "C-legacy:1700.502";
		initial.transaction((tx) => {
			initial.inbox.enqueue(tx, {
				messageId: humanMessageId,
				originKey: parentKey,
				originRefJson: JSON.stringify({ platform: "slack", kind: "channel", conversationId: "C-legacy" }),
				body: "human root",
				engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: "U-human" }),
			});
			initial.inbox.enqueue(tx, {
				messageId: botMessageId,
				originKey: parentKey,
				originRefJson: JSON.stringify({ platform: "slack", kind: "channel", conversationId: "C-legacy" }),
				body: "bot root",
				engagementJson: JSON.stringify({
					mentioned: true,
					group: true,
					authorId: "B-bot",
					authorIsBot: true,
				}),
			});
			initial.inbox.contextRecord(tx, {
				messageId: humanMessageId,
				originKey: parentKey,
				authorId: "U-human",
				authorName: "Alice",
				body: "한국어로 부탁해요.",
			});
			initial.inbox.contextRecord(tx, {
				messageId: botMessageId,
				originKey: parentKey,
				authorId: "B-bot",
				authorName: "Other Bot",
				body: "봇 루트입니다.",
			});
			initial.inbox.contextRecord(tx, {
				messageId: unknownMessageId,
				originKey: parentKey,
				authorId: "U-legacy",
				authorName: "Alice",
				body: "한국어 레거시 루트입니다.",
			});
		});
		initial.close();
		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE conversation_context DROP COLUMN author_is_bot;
				DELETE FROM schema_migrations WHERE version >= 68;
				DROP TABLE firstmate_release_receipts;
				DROP TABLE firstmate_release_intents;
				DROP TABLE firstmate_approvals;
				DROP TABLE firstmate_attempts;
				DROP TABLE firstmate_abandonments;
				DROP TABLE firstmate_assignments;
			`);
		} finally {
			legacy.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.inbox.contextRowByMessage(parentKey, humanMessageId)?.author_is_bot).toBe(0);
			expect(upgraded.inbox.contextRowByMessage(parentKey, botMessageId)?.author_is_bot).toBe(1);
			expect(upgraded.inbox.contextRowByMessage(parentKey, unknownMessageId)?.author_is_bot).toBeNull();
			const legacyUnknownThread: OriginRef = {
				platform: "slack",
				kind: "thread",
				conversationId: unknownMessageId,
				parentId: "C-legacy",
			};
			expect(upgraded.inbox.latestHumanBody(originKey(legacyUnknownThread))).toBeUndefined();
			const legacyBotThread: OriginRef = {
				platform: "slack",
				kind: "thread",
				conversationId: botMessageId,
				parentId: "C-legacy",
			};
			expect(upgraded.inbox.latestHumanBody(originKey(legacyBotThread))).toBeUndefined();
		} finally {
			upgraded.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a 0.5.6 schema-64 database repairs the skipped retry-budget migration while upgrading to schema 70", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v64-repair-66-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "schema-64-repair",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["schema64.tick"],
		});
		const eventId = `evt-${crypto.randomUUID()}`;
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "schema64.tick",
				payloadJson: "{}",
				firedAt: "2026-01-01T00:00:00.000Z",
			});
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(tx, eventId, "gateway_shutdown", "pre-repair shutdown");
		});
		initial.close();
		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DROP TABLE monitor_first_attempt_bind_observations;
				DELETE FROM schema_migrations WHERE version > 64 AND version < 1000;
			`);
			expect(legacy.query("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000").get()).toEqual({
				version: 64,
			});
		} finally {
			legacy.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.monitors.eventGet(eventId)).toBeDefined();
			const appliedAt66 = upgraded.core.schemaMigrationAppliedAt(66);
			if (appliedAt66 === undefined) throw new Error("schema 66 applied_at missing");
			expect(
				upgraded.monitors.firstAttemptBindSummary("1970-01-01T00:00:00.000Z", "2100-01-01T00:00:00.000Z").coverageStart,
			).toBe(appliedAt66);
		} finally {
			upgraded.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			expect(after.query("SELECT retry_budget_generation FROM monitor_events WHERE event_id = ?").get(eventId)).toEqual(
				{ retry_budget_generation: 0 },
			);
			expect(
				after.query("SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?").get(eventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(
				after
					.query("SELECT version FROM schema_migrations WHERE version >= 64 AND version < 1000 ORDER BY version")
					.values(),
			).toEqual([[64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
			expect(
				after
					.query(
						"SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'monitor_first_attempt_bind_observations'",
					)
					.get(),
			).toBeTruthy();
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("an existing schema-64 database records fresh migration-65 /monitor cutover and migration-66 observation coverage", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-schema64-monitor-cutover-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		initial.close();
		const legacyAppliedAt = "2020-01-01T00:00:00.000Z";
		const raw = new Database(path);
		try {
			raw.exec(
				"DROP TABLE monitor_first_attempt_bind_observations; DELETE FROM schema_migrations WHERE version >= 65 AND version < 1000",
			);
			raw.query("UPDATE schema_migrations SET applied_at = ? WHERE version = 64").run(legacyAppliedAt);
		} finally {
			raw.close();
		}
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			const appliedAt65 = upgraded.core.schemaMigrationAppliedAt(65);
			expect(appliedAt65).toBeDefined();
			expect(Date.parse(appliedAt65 as string)).toBeGreaterThan(Date.parse(legacyAppliedAt));
			expect(upgraded.inbox.slackMonitorCommandLegacyCutoffMs()).toBe(
				Date.parse(appliedAt65 as string) - HISTORY_RETENTION_MS,
			);
			const appliedAt66 = upgraded.core.schemaMigrationAppliedAt(66);
			if (appliedAt66 === undefined) throw new Error("schema 66 applied_at missing");
			expect(
				upgraded.monitors.firstAttemptBindSummary("1970-01-01T00:00:00.000Z", "2100-01-01T00:00:00.000Z").coverageStart,
			).toBe(appliedAt66);
		} finally {
			upgraded.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

function tableColumnNames(database: Database, table: string): string[] {
	return database
		.query<{ name: string }, []>(`PRAGMA table_info(${table})`)
		.all()
		.map((column) => column.name);
}

test("a released v0.5.6 schema-64 database upgrades to schema 70 with retry-budget columns and monitor operations", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v056-schema64-retry-budget-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "v056-schema64-retry",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["v056.tick"],
		});
		const eventId = crypto.randomUUID();
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "v056.tick",
				payloadJson: "{}",
				firedAt: "2026-01-01T00:00:00.000Z",
			});
			initial.monitors.eventIncrementAttempts(tx, eventId);
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(tx, eventId, "gateway_shutdown", "pre-v0.5.6 upgrade shutdown");
		});
		initial.close();
		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DELETE FROM schema_migrations WHERE version = 61;
				DELETE FROM schema_migrations WHERE version >= 65 AND version < 1000;
				UPDATE schema_migrations SET applied_at = '2020-01-01T00:00:00.000Z' WHERE version = 64;
				DELETE FROM meta WHERE key = 'monitor_retry_budget_upgrade_v1';
				DELETE FROM meta WHERE key LIKE 'monitor_operator_retry:%';
			`);
			expect(tableColumnNames(legacy, "monitor_events")).not.toContain("retry_budget_generation");
			expect(tableColumnNames(legacy, "monitor_failures")).not.toContain("retry_budget_generation");
			expect(
				legacy
					.query<{ version: number }, []>(
						"SELECT version FROM schema_migrations WHERE version >= 56 AND version < 1000 ORDER BY version",
					)
					.values(),
			).toEqual([[56], [57], [59], [60], [62], [63], [64]]);
			expect(
				legacy
					.query<{ version: number }, []>("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000")
					.get(),
			).toEqual({
				version: 64,
			});
		} finally {
			legacy.close();
		}

		const postUpgradeEventId = crypto.randomUUID();
		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(LATEST_SCHEMA_VERSION).toBe(75);
			expect(upgraded.monitors.eventGet(eventId)).toMatchObject({
				stage: "failed",
				dispatch_attempts: 1,
				retry_budget_generation: 0,
			});
			expect(upgraded.transaction((tx) => upgraded.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(
				true,
			);
			expect(upgraded.monitors.eventDispatchAttempts(eventId)).toBe(0);

			upgraded.transaction((tx) => {
				upgraded.monitors.eventCreate(tx, {
					eventId: postUpgradeEventId,
					monitorId: monitor.monitorId,
					eventType: "v056.tick",
					payloadJson: "{}",
					firedAt: "2026-01-02T00:00:00.000Z",
				});
				upgraded.monitors.eventIncrementAttempts(tx, postUpgradeEventId);
				upgraded.monitors.eventUpdate(tx, postUpgradeEventId, "failed");
				upgraded.monitors.failureRecord(tx, postUpgradeEventId, "authoring_turn_unresolved", "post-upgrade failure");
			});
			expect(upgraded.monitors.eventGet(postUpgradeEventId)).toMatchObject({ retry_budget_generation: 0 });
		} finally {
			upgraded.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			for (const table of ["monitor_events", "monitor_failures"]) {
				expect(tableColumnNames(after, table)).toContain("retry_budget_generation");
			}
			expect(
				after
					.query<{ retry_budget_generation: number }, [string]>(
						"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?",
					)
					.get(eventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(
				after
					.query<{ retry_budget_generation: number }, [string]>(
						"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?",
					)
					.get(postUpgradeEventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(
				after
					.query<{ version: number }, []>(
						"SELECT version FROM schema_migrations WHERE version >= 64 AND version < 1000 ORDER BY version",
					)
					.values(),
			).toEqual([[64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a base-stamped schema-65 database repairs retry-budget columns before monitor reconciliation", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-base-schema65-retry-budget-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "base-schema65-retry",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["base65.tick"],
		});
		const eventId = crypto.randomUUID();
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "base65.tick",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			initial.monitors.eventIncrementAttempts(tx, eventId);
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(tx, eventId, "gateway_shutdown", "base-stamped schema-65 shutdown");
		});
		initial.close();
		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DROP TABLE monitor_first_attempt_bind_observations;
				DELETE FROM schema_migrations WHERE version = 61;
				DELETE FROM schema_migrations WHERE version >= 65 AND version < 1000;
				UPDATE schema_migrations SET applied_at = '2020-01-01T00:00:00.000Z' WHERE version = 64;
				DELETE FROM meta WHERE key = 'monitor_retry_budget_upgrade_v1';
				DELETE FROM meta WHERE key LIKE 'monitor_operator_retry:%';
			`);
			// Emulate the base build opening this released v0.5.6 schema-64 database:
			// base migration 65 commits the reaction cleanup and schema marker without
			// the retry-budget repair.
			legacy.transaction(() => {
				legacy
					.query(
						"UPDATE conversation_context SET consumed_at = ? WHERE consumed_at IS NULL AND message_id LIKE 'reaction/%'",
					)
					.run(new Date().toISOString());
				legacy
					.query("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
					.run(65, new Date().toISOString());
			})();
			expect(tableColumnNames(legacy, "monitor_events")).not.toContain("retry_budget_generation");
			expect(tableColumnNames(legacy, "monitor_failures")).not.toContain("retry_budget_generation");
			expect(
				legacy
					.query<{ version: number }, []>(
						"SELECT version FROM schema_migrations WHERE version >= 56 AND version < 1000 ORDER BY version",
					)
					.values(),
			).toEqual([[56], [57], [59], [60], [62], [63], [64], [65]]);
			expect(
				legacy
					.query<{ version: number }, []>("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000")
					.get(),
			).toEqual({ version: 65 });
		} finally {
			legacy.close();
		}

		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.monitors.eventGet(eventId)).toMatchObject({
				stage: "failed",
				dispatch_attempts: 1,
				retry_budget_generation: 0,
			});
			expect(upgraded.monitors.eventsOpen().map((row) => row.event_id)).toContain(eventId);
			expect(upgraded.monitors.failureBackoffCode(eventId)).toBe("gateway_shutdown");
			expect(upgraded.transaction((tx) => upgraded.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(
				true,
			);
			expect(upgraded.monitors.eventDispatchAttempts(eventId)).toBe(0);
		} finally {
			upgraded.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			for (const table of ["monitor_events", "monitor_failures"]) {
				expect(tableColumnNames(after, table)).toContain("retry_budget_generation");
			}
			expect(
				after
					.query<{ retry_budget_generation: number }, [string]>(
						"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?",
					)
					.get(eventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(
				after
					.query<{ version: number }, []>(
						"SELECT version FROM schema_migrations WHERE version >= 64 AND version < 1000 ORDER BY version",
					)
					.values(),
			).toEqual([[64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
			expect(
				after
					.query(
						"SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'monitor_first_attempt_bind_observations'",
					)
					.get(),
			).toBeTruthy();
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a dev schema-64 database upgrades to schema 70 idempotently", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-dev-schema64-retry-budget-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "dev-schema64-retry",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["dev64.tick"],
		});
		const eventId = crypto.randomUUID();
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "dev64.tick",
				payloadJson: "{}",
				firedAt: "2026-01-01T00:00:00.000Z",
			});
			initial.monitors.eventIncrementAttempts(tx, eventId);
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(tx, eventId, "gateway_shutdown", "pre-dev64-upgrade shutdown");
		});
		initial.close();
		const schema64 = new Database(path);
		try {
			schema64.exec("DELETE FROM schema_migrations WHERE version >= 65 AND version < 1000");
			expect(
				schema64
					.query<{ version: number }, []>("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000")
					.get(),
			).toEqual({
				version: 64,
			});
			expect(tableColumnNames(schema64, "monitor_events")).toContain("retry_budget_generation");
			expect(tableColumnNames(schema64, "monitor_failures")).toContain("retry_budget_generation");
		} finally {
			schema64.close();
		}

		const first = await Store.open(path);
		try {
			expect(first.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(first.monitors.eventGet(eventId)).toMatchObject({ retry_budget_generation: 0 });
			expect(first.transaction((tx) => first.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(true);
		} finally {
			first.close();
		}
		const replay = new Database(path);
		try {
			replay.exec("DELETE FROM schema_migrations WHERE version >= 65 AND version < 1000");
		} finally {
			replay.close();
		}
		const second = await Store.open(path);
		try {
			expect(second.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(second.monitors.eventGet(eventId)).toMatchObject({ retry_budget_generation: 0 });
			expect(second.transaction((tx) => second.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
		} finally {
			second.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			for (const table of ["monitor_events", "monitor_failures"]) {
				expect(tableColumnNames(after, table).filter((name) => name === "retry_budget_generation")).toHaveLength(1);
			}
			expect(
				after
					.query<{ version: number }, []>(
						"SELECT version FROM schema_migrations WHERE version >= 64 AND version < 1000 ORDER BY version",
					)
					.values(),
			).toEqual([[64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
			const generation = after
				.query<{ retry_budget_generation: number | null }, [string]>(
					"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?",
				)
				.get(eventId);
			expect(generation).toEqual({ retry_budget_generation: 0 });
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a fresh database applies schema 70 with retry-budget columns and working monitor operations", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-fresh-schema65-retry-budget-"));
	const path = join(directory, "gateway.db");
	try {
		const fresh = await Store.open(path);
		let eventId = "";
		try {
			expect(fresh.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(LATEST_SCHEMA_VERSION).toBe(75);
			const monitor = new MonitorRegistry(fresh).add({
				name: "fresh-schema65-retry",
				trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
				eventTypes: ["fresh65.tick"],
			});
			eventId = crypto.randomUUID();
			fresh.transaction((tx) => {
				fresh.monitors.eventCreate(tx, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "fresh65.tick",
					payloadJson: "{}",
					firedAt: "2026-01-01T00:00:00.000Z",
				});
				fresh.monitors.eventIncrementAttempts(tx, eventId);
				fresh.monitors.eventUpdate(tx, eventId, "failed");
				fresh.monitors.failureRecord(tx, eventId, "gateway_shutdown", "fresh shutdown");
			});
			expect(fresh.monitors.eventGet(eventId)).toMatchObject({ retry_budget_generation: 0 });
			expect(fresh.transaction((tx) => fresh.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(true);
		} finally {
			fresh.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			for (const table of ["monitor_events", "monitor_failures"]) {
				expect(tableColumnNames(after, table)).toContain("retry_budget_generation");
			}
			expect(
				after
					.query<{ retry_budget_generation: number }, [string]>(
						"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?",
					)
					.get(eventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(
				after
					.query<{ version: number }, []>(
						"SELECT version FROM schema_migrations WHERE version >= 61 AND version < 1000 ORDER BY version",
					)
					.values(),
			).toEqual([[61], [62], [63], [64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a schema-63 database upgrades to schema 70 with retry-budget columns and monitor operations", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-v63-schema65-retry-budget-"));
	const path = join(directory, "gateway.db");
	try {
		const initial = await Store.open(path);
		const monitor = new MonitorRegistry(initial).add({
			name: "schema63-retry",
			trigger: { kind: "cron", schedule: "0 * * * *", timezone: "UTC" },
			eventTypes: ["schema63.tick"],
		});
		const eventId = crypto.randomUUID();
		initial.transaction((tx) => {
			initial.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "schema63.tick",
				payloadJson: "{}",
				firedAt: "2026-01-01T00:00:00.000Z",
			});
			initial.monitors.eventIncrementAttempts(tx, eventId);
			initial.monitors.eventUpdate(tx, eventId, "failed");
			initial.monitors.failureRecord(tx, eventId, "gateway_shutdown", "pre-schema63-upgrade shutdown");
		});
		initial.close();
		const legacy = new Database(path);
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DELETE FROM schema_migrations WHERE version > 63 AND version < 1000;
				DELETE FROM meta WHERE key = 'monitor_retry_budget_upgrade_v1';
				DELETE FROM meta WHERE key LIKE 'monitor_operator_retry:%';
			`);
			expect(
				legacy
					.query<{ version: number }, []>("SELECT MAX(version) AS version FROM schema_migrations WHERE version < 1000")
					.get(),
			).toEqual({
				version: 63,
			});
		} finally {
			legacy.close();
		}

		const upgraded = await Store.open(path);
		try {
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			expect(upgraded.monitors.eventGet(eventId)).toMatchObject({
				stage: "failed",
				dispatch_attempts: 1,
				retry_budget_generation: 0,
			});
			expect(upgraded.transaction((tx) => upgraded.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(
				true,
			);
			expect(upgraded.monitors.eventDispatchAttempts(eventId)).toBe(0);
		} finally {
			upgraded.close();
		}
		const after = new Database(path, { readonly: true });
		try {
			for (const table of ["monitor_events", "monitor_failures"]) {
				expect(tableColumnNames(after, table)).toContain("retry_budget_generation");
			}
			expect(
				after
					.query<{ retry_budget_generation: number }, [string]>(
						"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?",
					)
					.get(eventId),
			).toEqual({ retry_budget_generation: 0 });
			expect(
				after
					.query<{ version: number }, []>(
						"SELECT version FROM schema_migrations WHERE version >= 63 AND version < 1000 ORDER BY version",
					)
					.values(),
			).toEqual([[63], [64], [65], [66], [67], [68], [69], [70], [71], [72], [73], [74], [75]]);
		} finally {
			after.close();
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
