import { DatabaseStartupError } from "./errors";
import { LATEST_SCHEMA_VERSION, type MigrationHost } from "./migrations";

export const FORK_SCHEMA_BASE_VERSION = 1000;
export const FORK_LATEST_SCHEMA_VERSION = 1006;
export const LEGACY_FORK_VERSION_OFFSET = 954;
export const LEGACY_FORK_VERSIONS = [47, 48, 49, 50, 51] as const;
export const FIRST_MATE_TABLES = [
	"firstmate_assignments",
	"firstmate_attempts",
	"firstmate_abandonments",
	"firstmate_approvals",
	"firstmate_release_intents",
	"firstmate_release_receipts",
] as const;

if (LATEST_SCHEMA_VERSION >= FORK_SCHEMA_BASE_VERSION)
	throw new Error(
		`upstream schema ${LATEST_SCHEMA_VERSION} reached the reserved fork schema range ${FORK_SCHEMA_BASE_VERSION}`,
	);

export interface SchemaMigrationRow {
	readonly version: number;
	readonly applied_at: string;
}

export type SchemaHistoryKind = "current" | "fresh" | "legacy" | "upstream" | "ambiguous";

export interface SchemaHistory {
	readonly kind: SchemaHistoryKind;
	readonly rows: readonly SchemaMigrationRow[];
	readonly upstreamVersion: number;
	readonly forkVersion: number;
	readonly legacyEffectiveUpstreamVersion: number;
	readonly firstMateTableCount: number;
	readonly hasMonitorDeliveredFacts: boolean;
}

function maxVersion(rows: readonly SchemaMigrationRow[], predicate: (version: number) => boolean): number {
	let max = 0;
	for (const row of rows) if (predicate(row.version) && row.version > max) max = row.version;
	return max;
}

export function classifySchemaHistory(input: {
	readonly versions: readonly SchemaMigrationRow[];
	readonly firstMateTableCount: number;
	readonly hasMonitorDeliveredFacts: boolean;
}): SchemaHistory {
	const rows = [...input.versions].sort((left, right) => left.version - right.version);
	const upstreamVersion = maxVersion(rows, (version) => version < FORK_SCHEMA_BASE_VERSION);
	const forkVersion = maxVersion(rows, (version) => version >= FORK_SCHEMA_BASE_VERSION);
	const legacyRows = rows.filter((row) => row.version >= 47 && row.version <= 51).map((row) => row.version);
	const common = {
		rows,
		upstreamVersion,
		forkVersion,
		firstMateTableCount: input.firstMateTableCount,
		hasMonitorDeliveredFacts: input.hasMonitorDeliveredFacts,
	};
	if (forkVersion > 0) return { ...common, kind: "current", legacyEffectiveUpstreamVersion: upstreamVersion };
	if (legacyRows.length === 0) return { ...common, kind: "fresh", legacyEffectiveUpstreamVersion: upstreamVersion };
	const exactLegacySet =
		legacyRows.length === LEGACY_FORK_VERSIONS.length &&
		LEGACY_FORK_VERSIONS.every((version) => legacyRows.includes(version));
	if (
		exactLegacySet &&
		input.firstMateTableCount === FIRST_MATE_TABLES.length &&
		!input.hasMonitorDeliveredFacts &&
		upstreamVersion <= 51
	) {
		const legacyEffectiveUpstreamVersion = maxVersion(
			rows,
			(version) => version < 47 && version < FORK_SCHEMA_BASE_VERSION,
		);
		return { ...common, kind: "legacy", legacyEffectiveUpstreamVersion };
	}
	const pureUpstreamShape =
		input.hasMonitorDeliveredFacts && input.firstMateTableCount === 0 && legacyRows.includes(47);
	if (pureUpstreamShape) return { ...common, kind: "upstream", legacyEffectiveUpstreamVersion: upstreamVersion };
	return { ...common, kind: "ambiguous", legacyEffectiveUpstreamVersion: upstreamVersion };
}

export function describeAmbiguousSchemaHistory(history: SchemaHistory): string {
	const versions = history.rows.map((row) => row.version).join(",");
	return `ambiguous schema migration history versions=[${versions}] firstmate_tables=${history.firstMateTableCount} monitor_delivered_facts=${history.hasMonitorDeliveredFacts}`;
}

export function assertSchemaCeilings(history: SchemaHistory): void {
	if (history.kind === "ambiguous") {
		throw new DatabaseStartupError("ambiguous_schema", describeAmbiguousSchemaHistory(history));
	}
	const upstreamVersion = history.kind === "legacy" ? history.legacyEffectiveUpstreamVersion : history.upstreamVersion;
	if (upstreamVersion > LATEST_SCHEMA_VERSION) {
		throw new DatabaseStartupError(
			"newer_schema",
			`database schema ${upstreamVersion} is newer than supported schema ${LATEST_SCHEMA_VERSION}`,
		);
	}
	if (history.forkVersion > FORK_LATEST_SCHEMA_VERSION) {
		throw new DatabaseStartupError(
			"newer_schema",
			`database fork schema ${history.forkVersion} is newer than supported fork schema ${FORK_LATEST_SCHEMA_VERSION}`,
		);
	}
}

export interface ForkMigrationHost {
	readonly database: MigrationHost["database"];
	readonly forkSchemaVersion: number;
	withTransaction(operation: () => void): void;
}

function hasReceipt(host: ForkMigrationHost, version: number): boolean {
	return (
		host.database
			.statement<{ version: number }>("SELECT version FROM schema_migrations WHERE version = ?")
			.get(version) !== null
	);
}

export function runForkMigrations(host: ForkMigrationHost): void {
	const current = host.forkSchemaVersion;
	if (current > FORK_LATEST_SCHEMA_VERSION) {
		throw new DatabaseStartupError(
			"newer_schema",
			`database fork schema ${current} is newer than supported fork schema ${FORK_LATEST_SCHEMA_VERSION}`,
		);
	}
	const firstMateTableCount =
		host.database
			.statement<{ count: number }>(
				"SELECT COUNT(*) AS count FROM sqlite_master WHERE type = 'table' AND name IN ('firstmate_assignments','firstmate_attempts','firstmate_abandonments','firstmate_approvals','firstmate_release_intents','firstmate_release_receipts')",
			)
			.get()?.count ?? 0;
	if (!hasReceipt(host, 1001) || firstMateTableCount !== 6) {
		// A recorded receipt does not prove the FirstMate tables exist.
		// One migration for the whole FirstMate record. Owner evidence is independent of the
		// mutable native journal projections: no historical task import, no approval inference,
		// no reconstruction from native rows. thread_key, worktree_path, and git_dir are not
		// unique because an abandoned lane releases its reservation while keeping its evidence,
		// and a later task may reuse any of them. lane_name and (owner_id, message_id) stay unique.
		host.withTransaction(() => {
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS firstmate_assignments (
					task_id TEXT PRIMARY KEY,
					lane_name TEXT NOT NULL UNIQUE,
					owner_id TEXT NOT NULL,
					message_id TEXT NOT NULL,
					thread_key TEXT NOT NULL,
					worktree_path TEXT NOT NULL,
					git_dir TEXT NOT NULL,
					assignment_json TEXT NOT NULL,
					UNIQUE(owner_id, message_id)
				);
				CREATE TABLE IF NOT EXISTS firstmate_attempts (
					op_ref TEXT PRIMARY KEY,
					task_id TEXT NOT NULL REFERENCES firstmate_assignments(task_id),
					lane_name TEXT NOT NULL,
					ordinal INTEGER NOT NULL CHECK(ordinal >= 0),
					record_json TEXT NOT NULL,
					UNIQUE(task_id, ordinal)
				);
				CREATE INDEX IF NOT EXISTS firstmate_attempts_lane ON firstmate_attempts(lane_name);
				CREATE TABLE IF NOT EXISTS firstmate_abandonments (
					lane_name TEXT PRIMARY KEY,
					reason TEXT NOT NULL,
					abandoned_at TEXT NOT NULL
				);
			CREATE TABLE IF NOT EXISTS firstmate_approvals (
				approval_id TEXT PRIMARY KEY,
				task_id TEXT NOT NULL REFERENCES firstmate_assignments(task_id),
				op_ref TEXT NOT NULL REFERENCES firstmate_attempts(op_ref),
				owner_id TEXT NOT NULL,
				message_id TEXT NOT NULL,
				record_json TEXT NOT NULL CHECK(json_valid(record_json)),
				UNIQUE(owner_id, message_id)
			);
			CREATE TABLE IF NOT EXISTS firstmate_release_intents (
				release_id TEXT PRIMARY KEY,
				approval_id TEXT NOT NULL REFERENCES firstmate_approvals(approval_id),
				op_ref TEXT NOT NULL UNIQUE REFERENCES firstmate_attempts(op_ref),
				owner_id TEXT NOT NULL,
				message_id TEXT NOT NULL,
				record_json TEXT NOT NULL CHECK(json_valid(record_json)),
				UNIQUE(owner_id, message_id)
			);
			CREATE TABLE IF NOT EXISTS firstmate_release_receipts (
				release_id TEXT PRIMARY KEY REFERENCES firstmate_release_intents(release_id),
				record_json TEXT NOT NULL CHECK(json_valid(record_json))
			);
			`);
			for (const table of ["firstmate_assignments", "firstmate_attempts"]) {
				for (const action of ["UPDATE", "DELETE"]) {
					host.database.execute(`CREATE TRIGGER IF NOT EXISTS ${table}_immutable_${action.toLowerCase()}
						BEFORE ${action} ON ${table}
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate evidence'); END`);
				}
			}
			for (const table of ["firstmate_approvals", "firstmate_release_intents", "firstmate_release_receipts"]) {
				for (const action of ["UPDATE", "DELETE"]) {
					host.database.execute(`CREATE TRIGGER IF NOT EXISTS ${table}_immutable_${action.toLowerCase()}
						BEFORE ${action} ON ${table}
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate receipt'); END`);
				}
			}
			const recorded = host.database
				.statement<{ version: number }>("SELECT version FROM schema_migrations WHERE version = ?")
				.get(1001);
			if (recorded === null)
				host.database
					.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
					.run(1001, new Date().toISOString());
		});
	}
	const imagesColumnMissing = !host.database
		.statement<{ name: string }>("PRAGMA table_info(inbound_messages)")
		.all()
		.some((row) => row.name === "images_json");
	if (!hasReceipt(host, 1002) || imagesColumnMissing) {
		// Migration 42 was recorded on a binary that inserted the version row
		// without adding images_json. A later recorded version does not re-run 42.
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(inbound_messages)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("images_json"))
				host.database.execute("ALTER TABLE inbound_messages ADD COLUMN images_json TEXT");
			const recorded = host.database
				.statement<{ version: number }>("SELECT version FROM schema_migrations WHERE version = ?")
				.get(1002);
			if (recorded === null)
				host.database
					.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
					.run(1002, new Date().toISOString());
		});
	}
	const operationsSql =
		host.database
			.statement<{ sql: string | null }>(
				"SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'broker_operations'",
			)
			.get()?.sql ?? "";
	if (!hasReceipt(host, 1003) || (operationsSql !== "" && !operationsSql.includes("session.close_if_idle"))) {
		// A database that recorded schema 43 before this body rebuilt broker_operations
		// will not re-run that block. The version row does not prove the constraint.
		host.withTransaction(() => {
			const sql =
				host.database
					.statement<{ sql: string | null }>(
						"SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'broker_operations'",
					)
					.get()?.sql ?? "";
			if (sql !== "" && !sql.includes("session.close_if_idle")) {
				host.database.execute(`
					CREATE TABLE broker_operations_v43 (
						authority_key TEXT NOT NULL,
						operation TEXT NOT NULL CHECK(operation IN ('session.create','turn.prompt','session.close','session.close_if_idle')),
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
					INSERT INTO broker_operations_v43 (authority_key, operation, scope, operation_ref, request_json, state, result_json, created_at, completed_at)
						SELECT authority_key, operation, scope, operation_ref, request_json, state, result_json, created_at, completed_at FROM broker_operations;
					DROP TABLE broker_operations;
					ALTER TABLE broker_operations_v43 RENAME TO broker_operations;
					CREATE INDEX IF NOT EXISTS broker_operations_completed ON broker_operations(state, completed_at);
				`);
			}
			const recorded = host.database
				.statement<{ version: number }>("SELECT version FROM schema_migrations WHERE version = ?")
				.get(1003);
			if (recorded === null)
				host.database
					.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
					.run(1003, new Date().toISOString());
		});
	}
	const sourceColumnMissing = !host.database
		.statement<{ name: string }>("PRAGMA table_info(lane_reports)")
		.all()
		.some((row) => row.name === "source_op_ref");
	if (!hasReceipt(host, 1004) || sourceColumnMissing) {
		// A lane report names the child attempt it came from apart from its event identity
		// (child_op_ref). An attempt's own outcome report carries that attempt in both, so those
		// rows are filled here. A lane event recorded before this column named no attempt and stays NULL.
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(lane_reports)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("source_op_ref"))
				host.database.execute(`
					ALTER TABLE lane_reports ADD COLUMN source_op_ref TEXT;
					UPDATE lane_reports SET source_op_ref = child_op_ref
						WHERE child_op_ref IN (SELECT op_ref FROM work_attempt_runtime);
				`);
			const recorded = host.database
				.statement<{ version: number }>("SELECT version FROM schema_migrations WHERE version = ?")
				.get(1004);
			if (recorded === null)
				host.database
					.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
					.run(1004, new Date().toISOString());
		});
	}
	/* Upstream owns schema 44 and 45. A database created before this merge recorded those
	 * numbers for other steps, so its version row does not prove these objects exist. */
	const upstreamObjectMissing =
		(
			host.database
				.statement<{ sql: string | null }>("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'lane_jobs'")
				.get()?.sql ?? ""
		).includes("'disposed'") === false ||
		(
			host.database
				.statement<{ sql: string | null }>(
					"SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'conversation_context'",
				)
				.get()?.sql ?? ""
		).includes("context_row_id") === false;
	if (!hasReceipt(host, 1005) || upstreamObjectMissing) {
		host.withTransaction(() => {
			const laneJobsSql =
				host.database
					.statement<{ sql: string | null }>(
						"SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'lane_jobs'",
					)
					.get()?.sql ?? "";
			if (laneJobsSql !== "" && !laneJobsSql.includes("'disposed'")) {
				const sequence =
					host.database.statement<{ seq: number }>("SELECT seq FROM sqlite_sequence WHERE name = 'work_journal'").get()
						?.seq ?? 0;
				host.database.execute(`
				CREATE TABLE lane_jobs_v44 (
					job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL,
					state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','awaiting_checks','stalled','done','aborted','disposed')),
					record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
				);
				INSERT INTO lane_jobs_v44 SELECT * FROM lane_jobs;
				DROP TABLE lane_jobs;
				ALTER TABLE lane_jobs_v44 RENAME TO lane_jobs;
				CREATE TRIGGER lane_jobs_quarantine_update BEFORE UPDATE ON lane_jobs
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
				CREATE TRIGGER lane_jobs_quarantine_delete BEFORE DELETE ON lane_jobs
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
				CREATE TABLE work_journal_v44 (
					seq INTEGER PRIMARY KEY AUTOINCREMENT,
					entity TEXT NOT NULL CHECK(entity IN ('attempt','lane_job','delivery')),
					entity_key TEXT NOT NULL,
					event_type TEXT NOT NULL CHECK(event_type IN (
						'baseline','attempt_started','attempt_accepted','attempt_terminal','attempt_updated','attempt_settled','attempt_reconciled',
						'lane_job_running','lane_job_attempt_ended','lane_job_awaiting_operator','lane_job_awaiting_checks','lane_job_stalled','lane_job_done','lane_job_aborted','lane_job_disposed',
						'delivery_queued','delivery_inflight','delivery_confirmed','delivery_failed','delivery_expired','delivery_requeued','delivery_deleted'
					)),
					row_json TEXT CHECK(row_json IS NULL OR json_valid(row_json)), recorded_at TEXT NOT NULL
				);
				INSERT INTO work_journal_v44 SELECT * FROM work_journal;
				DROP TABLE work_journal;
				ALTER TABLE work_journal_v44 RENAME TO work_journal;
				CREATE INDEX work_journal_entity_key ON work_journal(entity, entity_key, seq);
				CREATE INDEX work_journal_recorded_at ON work_journal(recorded_at);
			`);
				host.database
					.statement("UPDATE sqlite_sequence SET seq = MAX(seq, ?) WHERE name = 'work_journal'")
					.run(sequence);
			}
			const contextSql =
				host.database
					.statement<{ sql: string | null }>(
						"SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'conversation_context'",
					)
					.get()?.sql ?? "";
			if (contextSql !== "" && !contextSql.includes("context_row_id")) {
				// Upstream schema 68 adds author_is_bot before this fork step runs. A rebuild that
				// dropped it would leave a schema-69 stamp without the column its readers query.
				const carriesAuthor = host.database
					.statement<{ name: string }>("PRAGMA table_info(conversation_context)")
					.all()
					.some((row) => row.name === "author_is_bot");
				const authorColumn = carriesAuthor ? "author_is_bot INTEGER," : "";
				const authorValue = carriesAuthor ? "author_is_bot, " : "";
				host.database.execute(`
				CREATE TABLE conversation_context_v45 (
					context_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
					message_id TEXT UNIQUE, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT,
					${authorColumn}
					body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT
				);
				INSERT INTO conversation_context_v45 (context_row_id, message_id, origin_key, author_id, author_name, ${authorValue}body, received_at, consumed_at)
					SELECT rowid, message_id, origin_key, author_id, author_name, ${authorValue}body, received_at, consumed_at FROM conversation_context;
				DROP TABLE conversation_context;
				ALTER TABLE conversation_context_v45 RENAME TO conversation_context;
				CREATE INDEX conversation_context_unread ON conversation_context (origin_key, consumed_at, received_at);
				CREATE INDEX conversation_context_retention ON conversation_context (consumed_at, received_at);
				INSERT INTO sqlite_sequence (name, seq)
					SELECT 'conversation_context', (SELECT COALESCE(MAX(floor_row_id), 0) FROM conversation_context_state)
					WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'conversation_context');
				UPDATE sqlite_sequence SET seq = MAX(seq, (SELECT COALESCE(MAX(floor_row_id), 0) FROM conversation_context_state))
					WHERE name = 'conversation_context';
			`);
			}
			const recorded = host.database
				.statement<{ version: number }>("SELECT version FROM schema_migrations WHERE version = ?")
				.get(1005);
			if (recorded === null)
				host.database
					.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
					.run(1005, new Date().toISOString());
		});
	}
	/* Upstream moved the change-only monitor schema into a shared idempotent body that 47 and
	 * 48 both call. A database that recorded either number under the older body may lack those
	 * objects, so one fork step checks them by name and creates only what is missing. */
	const monitorSchemaMissing =
		!host.database
			.statement<{ name: string }>("PRAGMA table_info(monitors)")
			.all()
			.some((row) => row.name === "change_only_policy") ||
		!forkObjectExists(host, "table", "monitor_delivered_facts") ||
		!forkObjectExists(host, "index", "monitor_fact_history") ||
		!forkObjectExists(host, "table", "monitor_fact_reservations") ||
		!forkObjectExists(host, "index", "monitor_fact_delivery");
	if (!hasReceipt(host, 1006) || monitorSchemaMissing) {
		host.withTransaction(() => {
			const columns = new Set(
				host.database
					.statement<{ name: string }>("PRAGMA table_info(monitors)")
					.all()
					.map((row) => row.name),
			);
			if (!columns.has("change_only_policy"))
				host.database.execute("ALTER TABLE monitors ADD COLUMN change_only_policy INTEGER NOT NULL DEFAULT 0");
			host.database.execute(`
				CREATE TABLE IF NOT EXISTS monitor_delivered_facts (
					monitor_id TEXT NOT NULL,
					origin_key TEXT NOT NULL,
					fact_key TEXT NOT NULL,
					revision TEXT NOT NULL,
					admission INTEGER NOT NULL,
					PRIMARY KEY(monitor_id, origin_key, fact_key),
					FOREIGN KEY(monitor_id) REFERENCES monitors(monitor_id)
				);
				CREATE INDEX IF NOT EXISTS monitor_fact_history ON monitor_delivered_facts(monitor_id, admission);
				CREATE TABLE IF NOT EXISTS monitor_fact_reservations (
					admission INTEGER PRIMARY KEY AUTOINCREMENT,
					monitor_id TEXT NOT NULL REFERENCES monitors(monitor_id),
					origin_key TEXT NOT NULL,
					fact_key TEXT NOT NULL,
					revision TEXT NOT NULL,
					delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
					UNIQUE(monitor_id, origin_key, fact_key, revision)
				);
				CREATE INDEX IF NOT EXISTS monitor_fact_delivery ON monitor_fact_reservations(delivery_id);
			`);
			const recorded = host.database
				.statement<{ version: number }>("SELECT version FROM schema_migrations WHERE version = ?")
				.get(1006);
			if (recorded === null)
				host.database
					.statement("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
					.run(1006, new Date().toISOString());
		});
	}
}

function forkObjectExists(host: ForkMigrationHost, type: "table" | "index", name: string): boolean {
	return (
		host.database
			.statement<{ name: string }>("SELECT name FROM sqlite_master WHERE type = ? AND name = ?")
			.get(type, name) !== null
	);
}
