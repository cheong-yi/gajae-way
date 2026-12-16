import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MonitorRegistry } from "../src/monitors/registry";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";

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
			legacy.exec("DELETE FROM schema_migrations WHERE version > 45");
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
			// Old binaries read this same maximum before allowing any migrations or work.
			expect(persisted.query("SELECT MAX(version) AS version FROM schema_migrations").get()).toEqual({ version: 51 });
			expect(persisted.query("SELECT COUNT(*) AS count FROM schema_migrations WHERE version = 46").get()).toEqual({
				count: 1,
			});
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

test("FirstMate is one migration at schema 47 after the upstream schema 46", async () => {
	const source = await Bun.file(new URL("../src/store/migrations.ts", import.meta.url)).text();
	const marker = "if (current " + String.fromCharCode(60) + " 46)";
	const start = source.indexOf(marker);
	expect(LATEST_SCHEMA_VERSION).toBe(51);
	expect(source.slice(0, start)).toContain("session.close_if_idle");
	expect(start).toBeGreaterThan(0);
	const nextMarker = "if (current " + String.fromCharCode(60);
	const next = source.indexOf(nextMarker, start + marker.length);
	const body = next === -1 ? source.slice(start) : source.slice(start, next);
	expect(source.slice(0, start)).not.toContain("firstmate_");
	expect(source.slice(start + body.length)).not.toContain("firstmate_");
	for (const table of [
		"firstmate_assignments",
		"firstmate_attempts",
		"firstmate_abandonments",
		"firstmate_approvals",
		"firstmate_release_intents",
		"firstmate_release_receipts",
	])
		expect(body).toContain(`CREATE TABLE IF NOT EXISTS ${table}`);
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-firstmate-one-migration-"));
	const path = join(directory, "gateway.db");
	try {
		const latest = await Store.open(path);
		latest.close();
		const rewound = new Database(path);
		rewound.exec(`
			DROP TABLE firstmate_release_receipts;
			DROP TABLE firstmate_release_intents;
			DROP TABLE firstmate_approvals;
			DROP TABLE firstmate_attempts;
			DROP TABLE firstmate_abandonments;
			DROP TABLE firstmate_assignments;
			DELETE FROM schema_migrations WHERE version > 45;
		`);
		expect(rewound.query<{ n: number }, []>("SELECT MAX(version) AS n FROM schema_migrations").get()?.n).toBe(45);
		rewound.close();

		const upgraded = await Store.open(path);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		upgraded.close();
		const after = new Database(path, { readonly: true });
		const added = after
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version > 45 AND version < 48")
			.all();
		expect(added).toEqual([{ version: 46 }, { version: 47 }]);
		const tables = after
			.query<{ name: string }, []>(
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'firstmate_%' ORDER BY name",
			)
			.all()
			.map((row) => row.name);
		after.close();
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

test("schema 48 adds images_json when migration 42 was recorded without it", async () => {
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
		upgraded.close();

		const after = new Database(path, { readonly: true });
		const columns = after
			.query<{ name: string }, []>("PRAGMA table_info(inbound_messages)")
			.all()
			.map((column) => column.name);
		const added = after
			.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 48")
			.all();
		after.close();
		expect(columns).toContain("images_json");
		expect(added).toEqual([{ version: 48 }]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 49 rebuilds broker_operations when recorded schema 43 lacks session.close_if_idle", async () => {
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
		const heal = after.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 49").all();
		after.close();
		expect(sql).toContain("session.close_if_idle");
		expect(heal).toEqual([{ version: 49 }]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 50 adds source_op_ref and fills it only for an attempt's own report", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-report-source-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.close();
		const raw = new Database(path);
		raw.exec("ALTER TABLE lane_reports DROP COLUMN source_op_ref; DELETE FROM schema_migrations WHERE version = 50");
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
		const heal = after.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 50").all();
		after.close();
		expect(rows).toEqual([
			{ child_op_ref: "gw-own-attempt", source_op_ref: "gw-own-attempt" },
			{ child_op_ref: "checks-child-event", source_op_ref: null },
		]);
		expect(heal).toEqual([{ version: 50 }]);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("schema 51 heals a database that recorded the fork's old schema 44 and 45 without upstream's objects", async () => {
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
			CREATE TABLE conversation_context_old (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT, body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT);
			INSERT INTO conversation_context_old (message_id, origin_key, author_id, author_name, body, received_at, consumed_at)
				SELECT message_id, origin_key, author_id, author_name, body, received_at, consumed_at FROM conversation_context;
			DROP TABLE conversation_context;
			ALTER TABLE conversation_context_old RENAME TO conversation_context;
			DELETE FROM schema_migrations WHERE version = 51;
		`);
		legacy
			.query(
				"INSERT INTO work_journal (seq, entity, entity_key, event_type, row_json, recorded_at) VALUES (7, 'lane_job', 'job-1', 'lane_job_done', NULL, '2026-12-01T00:00:00.000Z')",
			)
			.run();
		legacy
			.query(
				"INSERT INTO conversation_context (message_id, origin_key, body, received_at) VALUES ('m-1', 'loopback/loopback/one', 'old', '2026-12-01T00:00:00.000Z')",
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
			.query<{ context_row_id: number; message_id: string }, []>(
				"SELECT context_row_id, message_id FROM conversation_context",
			)
			.all();
		const heal = after.query<{ version: number }, []>("SELECT version FROM schema_migrations WHERE version = 51").all();
		after.close();
		expect(jobs).toContain("'disposed'");
		expect(journal).toContain("'lane_job_disposed'");
		expect(keptJob).toEqual({ state: "done" });
		expect(keptSeq?.seq).toBeGreaterThan(0);
		expect(context).toEqual([{ context_row_id: 1, message_id: "m-1" }]);
		expect(heal).toEqual([{ version: 51 }]);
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

test("a database that recorded schema 47 without the FirstMate tables gets them created once", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-firstmate-gap-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.close();
		const legacy = new Database(path);
		// A fork database recorded 47 (the images_json heal) without the FirstMate tables.
		legacy.exec(`
			DROP TABLE firstmate_release_receipts;
			DROP TABLE firstmate_release_intents;
			DROP TABLE firstmate_approvals;
			DROP TABLE firstmate_attempts;
			DROP TABLE firstmate_abandonments;
			DROP TABLE firstmate_assignments;
			DELETE FROM schema_migrations WHERE version > 47;
		`);
		legacy.close();

		for (let reopen = 0; reopen < 2; reopen++) {
			const upgraded = await Store.open(path);
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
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
				"SELECT version, COUNT(*) AS count FROM schema_migrations WHERE version = 47 GROUP BY version",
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
		expect(recorded).toEqual([{ version: 47, count: 1 }]);
		expect(duplicates?.count).toBe(0);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a fork database that recorded the old 46 through 50 ends at 51 with no duplicate rows and no data loss", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-drill-fork-renumber-"));
	const path = join(directory, "gateway.db");
	try {
		const current = await Store.open(path);
		current.transaction((tx) =>
			current.work.putLaneJob(tx, {
				jobId: "job-renumber",
				laneKey: "work/task/renumber",
				state: "done",
				lane: { branch: "lane/renumber", worktreePath: "/tmp/renumber" },
				json: JSON.stringify({ jobId: "job-renumber" }),
				createdAt: "2026-12-01T00:00:00.000Z",
				updatedAt: "2026-12-01T00:00:00.000Z",
			}),
		);
		current.close();
		const legacy = new Database(path);
		legacy.exec("DELETE FROM schema_migrations WHERE version = 51");
		legacy.exec(
			"INSERT INTO conversation_context (message_id, origin_key, body, received_at) VALUES ('m-renumber', 'loopback/loopback/one', 'kept', '2026-12-01T00:00:00.000Z')",
		);
		expect(
			legacy.query<{ n: number }, []>("SELECT MAX(version) AS n FROM schema_migrations").get()?.n,
		).toBe(50);
		legacy.close();

		for (let reopen = 0; reopen < 2; reopen++) {
			const upgraded = await Store.open(path);
			expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
			upgraded.close();
		}

		const after = new Database(path, { readonly: true });
		const max = after.query<{ n: number }, []>("SELECT MAX(version) AS n FROM schema_migrations").get()?.n;
		const duplicates = after
			.query<{ count: number }, []>(
				"SELECT COUNT(*) AS count FROM (SELECT version FROM schema_migrations GROUP BY version HAVING COUNT(*) > 1)",
			)
			.get();
		const latest = after
			.query<{ version: number; count: number }, []>(
				"SELECT version, COUNT(*) AS count FROM schema_migrations WHERE version BETWEEN 46 AND 51 GROUP BY version ORDER BY version",
			)
			.all();
		const job = after
			.query<{ state: string }, []>("SELECT state FROM lane_jobs WHERE job_id = 'job-renumber'")
			.get();
		const context = after
			.query<{ body: string }, []>("SELECT body FROM conversation_context WHERE message_id = 'm-renumber'")
			.get();
		after.close();
		expect(max).toBe(51);
		expect(duplicates?.count).toBe(0);
		expect(latest).toEqual([
			{ version: 46, count: 1 },
			{ version: 47, count: 1 },
			{ version: 48, count: 1 },
			{ version: 49, count: 1 },
			{ version: 50, count: 1 },
			{ version: 51, count: 1 },
		]);
		expect(job).toEqual({ state: "done" });
		expect(context).toEqual({ body: "kept" });
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
