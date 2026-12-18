-- Schema captured from fork dev e11bf9d89 (upstream 48, fork 1005) by opening a temp database with
-- that checkout's Store.open. Only schema_migrations.applied_at was normalized to fixed values.
BEGIN;
CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
CREATE TABLE broker_authority (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), authority_key TEXT NOT NULL);
CREATE TABLE sessions (origin_key TEXT PRIMARY KEY, gjc_session_id TEXT NOT NULL, created_at TEXT NOT NULL, epoch INTEGER NOT NULL DEFAULT 0, last_activity_at TEXT, origin_ref_json TEXT, turn_count INTEGER NOT NULL DEFAULT 0, last_bootstrapped_epoch INTEGER NOT NULL DEFAULT -1, bootstrap_applied_at TEXT, bootstrap_sections_json TEXT NOT NULL DEFAULT '[]', bootstrap_byte_count INTEGER NOT NULL DEFAULT 0, bootstrap_truncated INTEGER NOT NULL DEFAULT 0 CHECK(bootstrap_truncated IN (0,1)), bootstrap_diagnostics_json TEXT NOT NULL DEFAULT '[]', agents_md_epoch INTEGER NOT NULL DEFAULT -1, agents_md_digest TEXT);
CREATE TABLE deliveries (delivery_id TEXT PRIMARY KEY, turn_id TEXT NOT NULL, origin_key TEXT NOT NULL, payload_json TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('pending','inflight','confirmed','failed_ambiguous','expired')), attempts INTEGER NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, last_error TEXT);
CREATE TABLE recall_snippets (id INTEGER PRIMARY KEY AUTOINCREMENT, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, text TEXT NOT NULL, at TEXT NOT NULL);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE memory_intents (id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload_json TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('queued','written','committed','receipted','quarantined')), created_at TEXT NOT NULL, updated_at TEXT NOT NULL, quarantine_reason TEXT, attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0 AND typeof(attempts) = 'integer'));
CREATE TABLE monitors (monitor_id TEXT PRIMARY KEY, name TEXT NOT NULL, trigger_json TEXT NOT NULL, event_types_json TEXT NOT NULL, burst_policy TEXT NOT NULL, channel_target_json TEXT, enabled INTEGER NOT NULL, created_at TEXT NOT NULL, instruction TEXT, model_json TEXT, service_tier TEXT, procedure_files_json TEXT, overlap TEXT NOT NULL DEFAULT 'queue' CHECK(overlap IN ('queue','skip')), context_roll_tokens INTEGER, change_only_policy INTEGER NOT NULL DEFAULT 0);
CREATE TABLE authored_outputs (event_id TEXT PRIMARY KEY, output_text TEXT NOT NULL, authored_at TEXT NOT NULL, fact_key TEXT, revision TEXT);
CREATE TABLE monitor_failures (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL, code TEXT NOT NULL, detail TEXT NOT NULL, failed_at TEXT NOT NULL, protocol_reason TEXT CHECK(protocol_reason IS NULL OR protocol_reason IN ('protocol_response_not_array', 'protocol_entry_missing_field', 'protocol_unknown_event', 'protocol_duplicate_event', 'protocol_omitted_event', 'protocol_unparseable_json', 'protocol_off_contract')), response_byte_length INTEGER CHECK(response_byte_length IS NULL OR (typeof(response_byte_length) = 'integer' AND response_byte_length BETWEEN 0 AND 9007199254740991)), response_entry_count INTEGER CHECK(response_entry_count IS NULL OR (typeof(response_entry_count) = 'integer' AND response_entry_count BETWEEN 0 AND 9007199254740991)), session_id TEXT, op_ref TEXT);
CREATE TABLE monitor_slots (monitor_id TEXT NOT NULL, slot_at TEXT NOT NULL, created_at TEXT NOT NULL, event_id TEXT, PRIMARY KEY (monitor_id, slot_at));
CREATE TABLE dispatch_leases (event_id TEXT PRIMARY KEY, owner TEXT NOT NULL, lease_id TEXT NOT NULL, acquired_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE conversation_context_state (origin_key TEXT PRIMARY KEY, floor_at TEXT, floor_row_id INTEGER NOT NULL DEFAULT 0, expired_count INTEGER NOT NULL DEFAULT 0, truncated_count INTEGER NOT NULL DEFAULT 0, omitted_oldest_at TEXT, omitted_newest_at TEXT, last_omitted_at TEXT, pending_expired_count INTEGER NOT NULL DEFAULT 0, pending_truncated_count INTEGER NOT NULL DEFAULT 0, pending_omitted_oldest_at TEXT, pending_omitted_newest_at TEXT, omission_revision INTEGER NOT NULL DEFAULT 0);
CREATE TABLE conversation_model (origin_key TEXT PRIMARY KEY, selection_json TEXT NOT NULL, set_by TEXT, updated_at TEXT NOT NULL);
CREATE TABLE session_tail_cursors (session_id TEXT PRIMARY KEY, cursor TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE "inbound_messages" (message_id TEXT PRIMARY KEY, origin_key TEXT NOT NULL, origin_ref_json TEXT NOT NULL, body TEXT NOT NULL, engagement_json TEXT, state TEXT NOT NULL CHECK(state IN ('pending','processing','done')), received_at TEXT NOT NULL, turn_role TEXT CHECK(turn_role IS NULL OR turn_role IN ('trigger', 'steer')), turn_epoch INTEGER, turn_state TEXT CHECK(turn_state IS NULL OR turn_state IN ('bound', 'accepted', 'done')), turn_op_ref TEXT, bound_session_id TEXT, dispatched_at TEXT, terminal_delivery_id TEXT, source TEXT NOT NULL DEFAULT 'platform' CHECK(source IN ('platform','lane_report')), send_attempted_at TEXT, send_context_json TEXT, images_json TEXT);
CREATE TABLE work_attempt_runtime (
				op_ref TEXT PRIMARY KEY, job_id TEXT NOT NULL, lane_key TEXT NOT NULL,
				session_id TEXT NOT NULL, version INTEGER NOT NULL CHECK(version >= 0),
				settled_at TEXT, delivery_id TEXT NOT NULL UNIQUE,
				record_json TEXT NOT NULL CHECK(length(record_json) <= 16384));
CREATE TABLE broker_owned_bindings (
					authority_key TEXT NOT NULL, session_id TEXT NOT NULL, origin_key TEXT NOT NULL,
					epoch INTEGER NOT NULL CHECK(epoch >= 0), repo TEXT NOT NULL, created_at TEXT NOT NULL,
					PRIMARY KEY(authority_key, session_id), UNIQUE(authority_key, origin_key, epoch));
CREATE TABLE broker_tail_cursors (
					authority_key TEXT NOT NULL, session_id TEXT NOT NULL, cursor TEXT NOT NULL, updated_at TEXT NOT NULL,
					PRIMARY KEY(authority_key, session_id));
CREATE TABLE broker_cutovers (
					id TEXT PRIMARY KEY, old_authority TEXT, target_authority TEXT NOT NULL UNIQUE,
					evidence TEXT NOT NULL, disposition TEXT NOT NULL CHECK(disposition IN ('quiescent','quarantine')),
					snapshot_json TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE broker_quarantine (
					kind TEXT NOT NULL CHECK(kind IN ('inbound','work','monitor')), subject_id TEXT NOT NULL,
					cutover_id TEXT NOT NULL, PRIMARY KEY(kind, subject_id));
CREATE TABLE broker_retired_sessions (session_id TEXT PRIMARY KEY, cutover_id TEXT NOT NULL);
CREATE TABLE lane_reports (
					report_id TEXT PRIMARY KEY,
					parent_name TEXT NOT NULL,
					child_name TEXT NOT NULL,
					child_op_ref TEXT NOT NULL UNIQUE,
					body TEXT NOT NULL CHECK(length(CAST(body AS BLOB)) <= 2048),
					root_json TEXT,
					state TEXT NOT NULL CHECK(state IN ('pending','claimed','consumed','fallback','held','undeliverable')),
					claim_kind TEXT CHECK(claim_kind IS NULL OR claim_kind IN ('steer','wake')),
					claim_ref TEXT,
					claim_target_op_ref TEXT,
					claim_seq INTEGER NOT NULL DEFAULT 0 CHECK(claim_seq >= 0),
					hold_reason TEXT,
					consumed_op_ref TEXT,
					created_at TEXT NOT NULL,
					updated_at TEXT NOT NULL, source_op_ref TEXT,
					CHECK(state NOT IN ('claimed','held') OR (claim_kind IS NOT NULL AND claim_ref IS NOT NULL)),
					CHECK(state <> 'pending' OR (claim_kind IS NULL AND claim_ref IS NULL AND claim_target_op_ref IS NULL)),
					CHECK(claim_kind IS NULL OR claim_seq > 0),
					CHECK(claim_kind IS NULL OR claim_kind <> 'steer' OR claim_target_op_ref IS NOT NULL),
					CHECK(claim_kind IS NULL OR claim_kind <> 'wake' OR claim_target_op_ref IS NULL),
					CHECK((state = 'consumed' AND consumed_op_ref IS NOT NULL) OR (state <> 'consumed' AND consumed_op_ref IS NULL))
				);
CREATE TABLE "monitor_events" (event_id TEXT PRIMARY KEY, monitor_id TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL, fired_at TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('admitted','batched','dispatched','authored','delivered','authored_no_delivery','failed','failed_no_retry','skipped','contract_unmet')), batch_id TEXT, dispatch_attempts INTEGER NOT NULL DEFAULT 0, skipped_by TEXT, updated_at TEXT NOT NULL, procedure_json TEXT);
CREATE TABLE cross_session_watches (
				watch_id TEXT PRIMARY KEY,
				watcher_origin_key TEXT NOT NULL,
				watcher_origin_ref_json TEXT NOT NULL,
				watched_origin_key TEXT NOT NULL,
				watched_origin_ref_json TEXT NOT NULL,
				handoff_chain_json TEXT NOT NULL,
				reason TEXT NOT NULL,
				expires_at TEXT NOT NULL,
				state TEXT NOT NULL CHECK(state IN ('pending','fired','expired')),
				registered_at TEXT NOT NULL,
				triggered_message_id TEXT,
				triggered_at TEXT,
				CHECK((state = 'fired' AND triggered_message_id IS NOT NULL AND triggered_at IS NOT NULL) OR (state <> 'fired' AND triggered_message_id IS NULL AND triggered_at IS NULL))
			);
CREATE TABLE thread_mutes (
					thread_origin_key TEXT PRIMARY KEY,
					muted_at TEXT NOT NULL,
					CHECK(thread_origin_key LIKE 'slack/thread/%' OR thread_origin_key LIKE 'discord/thread/%')
				);
CREATE TABLE "broker_operations" (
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
CREATE TABLE "lane_jobs" (
					job_id TEXT PRIMARY KEY, lane_key TEXT NOT NULL UNIQUE, branch TEXT NOT NULL, worktree_path TEXT NOT NULL,
					state TEXT NOT NULL CHECK(state IN ('running','attempt_ended','awaiting_operator','awaiting_checks','stalled','done','aborted','disposed')),
					record_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
				);
CREATE TABLE "work_journal" (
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
CREATE TABLE "conversation_context" (
					context_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
					message_id TEXT UNIQUE, origin_key TEXT NOT NULL, author_id TEXT, author_name TEXT,
					body TEXT NOT NULL, received_at TEXT NOT NULL, consumed_at TEXT
				);
CREATE TABLE monitor_delivered_facts (
					monitor_id TEXT NOT NULL,
					origin_key TEXT NOT NULL,
					fact_key TEXT NOT NULL,
					revision TEXT NOT NULL,
					admission INTEGER NOT NULL,
					PRIMARY KEY(monitor_id, origin_key, fact_key),
					FOREIGN KEY(monitor_id) REFERENCES monitors(monitor_id)
				);
CREATE TABLE monitor_fact_reservations (
					admission INTEGER PRIMARY KEY AUTOINCREMENT,
					monitor_id TEXT NOT NULL REFERENCES monitors(monitor_id),
					origin_key TEXT NOT NULL,
					fact_key TEXT NOT NULL,
					revision TEXT NOT NULL,
					delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
					UNIQUE(monitor_id, origin_key, fact_key, revision)
				);
CREATE TABLE monitor_delivery_facts (
					delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
					monitor_id TEXT NOT NULL REFERENCES monitors(monitor_id),
					origin_key TEXT NOT NULL,
					fact_key TEXT NOT NULL,
					revision TEXT NOT NULL,
					admission INTEGER NOT NULL,
					PRIMARY KEY(delivery_id, monitor_id, origin_key, fact_key, revision)
				);
CREATE TABLE firstmate_assignments (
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
CREATE TABLE firstmate_attempts (
					op_ref TEXT PRIMARY KEY,
					task_id TEXT NOT NULL REFERENCES firstmate_assignments(task_id),
					lane_name TEXT NOT NULL,
					ordinal INTEGER NOT NULL CHECK(ordinal >= 0),
					record_json TEXT NOT NULL,
					UNIQUE(task_id, ordinal)
				);
CREATE TABLE firstmate_abandonments (
					lane_name TEXT PRIMARY KEY,
					reason TEXT NOT NULL,
					abandoned_at TEXT NOT NULL
				);
CREATE TABLE firstmate_approvals (
				approval_id TEXT PRIMARY KEY,
				task_id TEXT NOT NULL REFERENCES firstmate_assignments(task_id),
				op_ref TEXT NOT NULL REFERENCES firstmate_attempts(op_ref),
				owner_id TEXT NOT NULL,
				message_id TEXT NOT NULL,
				record_json TEXT NOT NULL CHECK(json_valid(record_json)),
				UNIQUE(owner_id, message_id)
			);
CREATE TABLE firstmate_release_intents (
				release_id TEXT PRIMARY KEY,
				approval_id TEXT NOT NULL REFERENCES firstmate_approvals(approval_id),
				op_ref TEXT NOT NULL UNIQUE REFERENCES firstmate_attempts(op_ref),
				owner_id TEXT NOT NULL,
				message_id TEXT NOT NULL,
				record_json TEXT NOT NULL CHECK(json_valid(record_json)),
				UNIQUE(owner_id, message_id)
			);
CREATE TABLE firstmate_release_receipts (
				release_id TEXT PRIMARY KEY REFERENCES firstmate_release_intents(release_id),
				record_json TEXT NOT NULL CHECK(json_valid(record_json))
			);
CREATE INDEX monitor_failures_event ON monitor_failures (event_id, failed_at);
CREATE INDEX dispatch_leases_expiry ON dispatch_leases (expires_at);
CREATE INDEX inbound_messages_claim ON inbound_messages (origin_key, state, received_at);
CREATE UNIQUE INDEX inbound_messages_nonterminal_trigger ON inbound_messages (origin_key, turn_epoch) WHERE turn_role = 'trigger' AND turn_state IN ('bound', 'accepted');
CREATE UNIQUE INDEX inbound_messages_turn_trigger ON inbound_messages (turn_op_ref) WHERE turn_role = 'trigger';
CREATE UNIQUE INDEX work_attempt_open_lane ON work_attempt_runtime(lane_key) WHERE settled_at IS NULL;
CREATE INDEX lane_reports_parent_state ON lane_reports(parent_name, state, created_at);
CREATE INDEX inbound_messages_gc ON inbound_messages(received_at) WHERE state = 'done';
CREATE INDEX deliveries_gc ON deliveries(state, updated_at);
CREATE INDEX deliveries_turn ON deliveries(turn_id);
CREATE INDEX lane_reports_gc ON lane_reports(updated_at) WHERE state IN ('consumed','fallback','undeliverable');
CREATE INDEX monitor_slots_gc ON monitor_slots(slot_at);
CREATE INDEX memory_intents_open ON memory_intents(created_at) WHERE state <> 'receipted';
CREATE INDEX monitor_events_monitor_stage ON monitor_events (monitor_id, stage);
CREATE INDEX monitor_events_gc ON monitor_events(updated_at) WHERE stage IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet');
CREATE INDEX monitor_events_open ON monitor_events(fired_at) WHERE stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet');
CREATE INDEX monitor_events_batch ON monitor_events(batch_id);
CREATE INDEX monitor_events_authored ON monitor_events(batch_id) WHERE stage = 'authored';
CREATE INDEX monitor_events_monitor ON monitor_events(monitor_id, fired_at);
CREATE UNIQUE INDEX cross_session_watches_pending_pair ON cross_session_watches(watcher_origin_key, watched_origin_key) WHERE state = 'pending';
CREATE INDEX cross_session_watches_pending_target ON cross_session_watches(watched_origin_key, expires_at) WHERE state = 'pending';
CREATE INDEX cross_session_watches_retention ON cross_session_watches(state, expires_at, triggered_at);
CREATE INDEX broker_operations_completed ON broker_operations(state, completed_at);
CREATE INDEX work_journal_entity_key ON work_journal(entity, entity_key, seq);
CREATE INDEX work_journal_recorded_at ON work_journal(recorded_at);
CREATE INDEX conversation_context_unread ON conversation_context (origin_key, consumed_at, received_at);
CREATE INDEX conversation_context_retention ON conversation_context (consumed_at, received_at);
CREATE INDEX monitor_fact_history ON monitor_delivered_facts(monitor_id, admission);
CREATE INDEX monitor_fact_delivery ON monitor_fact_reservations(delivery_id);
CREATE INDEX monitor_delivery_fact_delivery ON monitor_delivery_facts(delivery_id);
CREATE INDEX firstmate_attempts_lane ON firstmate_attempts(lane_name);
CREATE TRIGGER broker_owned_bindings_immutable_update BEFORE UPDATE ON broker_owned_bindings BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
CREATE TRIGGER broker_owned_bindings_immutable_delete BEFORE DELETE ON broker_owned_bindings BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
CREATE TRIGGER broker_cutovers_immutable_update BEFORE UPDATE ON broker_cutovers BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
CREATE TRIGGER broker_cutovers_immutable_delete BEFORE DELETE ON broker_cutovers BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
CREATE TRIGGER broker_quarantine_immutable_update BEFORE UPDATE ON broker_quarantine BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
CREATE TRIGGER broker_quarantine_immutable_delete BEFORE DELETE ON broker_quarantine BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
CREATE TRIGGER broker_retired_sessions_immutable_update BEFORE UPDATE ON broker_retired_sessions BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
CREATE TRIGGER broker_retired_sessions_immutable_delete BEFORE DELETE ON broker_retired_sessions BEGIN SELECT RAISE(ABORT, 'immutable broker provenance'); END;
CREATE TRIGGER inbound_messages_quarantine_update BEFORE UPDATE ON inbound_messages
					WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'inbound' AND subject_id = OLD.message_id)
					BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER inbound_messages_quarantine_delete BEFORE DELETE ON inbound_messages
					WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'inbound' AND subject_id = OLD.message_id)
					BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER authored_outputs_quarantine_update BEFORE UPDATE ON authored_outputs
					WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'monitor' AND subject_id = OLD.event_id)
					BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER authored_outputs_quarantine_delete BEFORE DELETE ON authored_outputs
					WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'monitor' AND subject_id = OLD.event_id)
					BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER work_attempt_runtime_quarantine_update BEFORE UPDATE ON work_attempt_runtime
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER work_attempt_runtime_quarantine_delete BEFORE DELETE ON work_attempt_runtime
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER monitor_events_quarantine_update BEFORE UPDATE ON monitor_events
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'monitor' AND subject_id = OLD.event_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER monitor_events_quarantine_delete BEFORE DELETE ON monitor_events
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'monitor' AND subject_id = OLD.event_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER lane_jobs_quarantine_update BEFORE UPDATE ON lane_jobs
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER lane_jobs_quarantine_delete BEFORE DELETE ON lane_jobs
				WHEN EXISTS (SELECT 1 FROM broker_quarantine WHERE kind = 'work' AND subject_id = OLD.job_id)
				BEGIN SELECT RAISE(ABORT, 'broker authority: quarantined'); END;
CREATE TRIGGER firstmate_assignments_immutable_update
						BEFORE UPDATE ON firstmate_assignments
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate evidence'); END;
CREATE TRIGGER firstmate_assignments_immutable_delete
						BEFORE DELETE ON firstmate_assignments
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate evidence'); END;
CREATE TRIGGER firstmate_attempts_immutable_update
						BEFORE UPDATE ON firstmate_attempts
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate evidence'); END;
CREATE TRIGGER firstmate_attempts_immutable_delete
						BEFORE DELETE ON firstmate_attempts
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate evidence'); END;
CREATE TRIGGER firstmate_approvals_immutable_update
						BEFORE UPDATE ON firstmate_approvals
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate receipt'); END;
CREATE TRIGGER firstmate_approvals_immutable_delete
						BEFORE DELETE ON firstmate_approvals
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate receipt'); END;
CREATE TRIGGER firstmate_release_intents_immutable_update
						BEFORE UPDATE ON firstmate_release_intents
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate receipt'); END;
CREATE TRIGGER firstmate_release_intents_immutable_delete
						BEFORE DELETE ON firstmate_release_intents
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate receipt'); END;
CREATE TRIGGER firstmate_release_receipts_immutable_update
						BEFORE UPDATE ON firstmate_release_receipts
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate receipt'); END;
CREATE TRIGGER firstmate_release_receipts_immutable_delete
						BEFORE DELETE ON firstmate_release_receipts
						BEGIN SELECT RAISE(ABORT, 'immutable FirstMate receipt'); END;
INSERT INTO schema_migrations(version, applied_at) VALUES (1, '2026-10-01T00:00:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (2, '2026-10-01T00:01:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (3, '2026-10-01T00:02:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (4, '2026-10-01T00:03:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (5, '2026-10-01T00:04:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (6, '2026-10-01T00:05:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (7, '2026-10-01T00:06:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (8, '2026-10-01T00:07:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (9, '2026-10-01T00:08:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (10, '2026-10-01T00:09:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (11, '2026-10-01T00:10:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (12, '2026-10-01T00:11:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (13, '2026-10-01T00:12:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (14, '2026-10-01T00:13:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (15, '2026-10-01T00:14:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (16, '2026-10-01T00:15:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (17, '2026-10-01T00:16:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (18, '2026-10-01T00:17:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (19, '2026-10-01T00:18:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (20, '2026-10-01T00:19:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (21, '2026-10-01T00:20:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (22, '2026-10-01T00:21:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (23, '2026-10-01T00:22:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (24, '2026-10-01T00:23:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (25, '2026-10-01T00:24:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (26, '2026-10-01T00:25:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (27, '2026-10-01T00:26:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (28, '2026-10-01T00:27:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (29, '2026-10-01T00:28:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (30, '2026-10-01T00:29:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (31, '2026-10-01T00:30:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (32, '2026-10-01T00:31:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (33, '2026-10-01T00:32:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (34, '2026-10-01T00:33:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (35, '2026-10-01T00:34:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (36, '2026-10-01T00:35:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (37, '2026-10-01T00:36:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (38, '2026-10-01T00:37:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (39, '2026-10-01T00:38:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (40, '2026-10-01T00:39:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (41, '2026-10-01T00:40:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (42, '2026-10-01T00:41:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (43, '2026-10-01T00:42:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (44, '2026-10-01T00:43:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (45, '2026-10-01T00:44:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (46, '2026-10-01T00:45:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (47, '2026-10-01T00:46:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (48, '2026-10-01T00:47:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (1000, '2026-10-01T00:48:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (1001, '2026-10-01T00:49:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (1002, '2026-10-01T00:50:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (1003, '2026-10-01T00:51:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (1004, '2026-10-01T00:52:00.000Z');
INSERT INTO schema_migrations(version, applied_at) VALUES (1005, '2026-10-01T00:53:00.000Z');
COMMIT;
