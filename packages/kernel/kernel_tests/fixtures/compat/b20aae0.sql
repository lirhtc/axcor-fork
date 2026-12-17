BEGIN TRANSACTION;
CREATE TABLE events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        uuid TEXT UNIQUE,
        run_id TEXT,
        context TEXT,
        session_id TEXT NOT NULL,
        iteration INTEGER NOT NULL,
        timestamp TEXT NOT NULL,
        event_type TEXT NOT NULL,
        data TEXT NOT NULL,
        created_at TEXT DEFAULT (datetime('now'))
    );
CREATE TABLE run_driver_snapshots (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
        seq INTEGER NOT NULL,
        blob TEXT NOT NULL,
        content_hash TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
CREATE TABLE run_driver_state (
        run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
        blob TEXT NOT NULL,
        projection TEXT,
        updated_at TEXT NOT NULL
    );
INSERT INTO "run_driver_state" VALUES('2809a4f6bb1a','{"schema_version": 1, "phase": "paused"}',NULL,'2026-12-17T01:34:26.084156+00:00');
INSERT INTO "run_driver_state" VALUES('711054eba610','{"schema_version": 1, "phase": "completed"}',NULL,'2026-12-17T01:34:26.084948+00:00');
INSERT INTO "run_driver_state" VALUES('c6e106a7e41b','{"schema_version": 1, "phase": "failed"}',NULL,'2026-12-17T01:34:26.085300+00:00');
INSERT INTO "run_driver_state" VALUES('525e162a8983','{"schema_version": 1, "phase": "running"}',NULL,'2026-12-17T01:34:26.085680+00:00');
CREATE TABLE run_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT NOT NULL,
        context TEXT,
        timestamp TEXT NOT NULL,
        event_type TEXT NOT NULL,
        data TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
CREATE TABLE run_sessions (
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        session_id TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'executor',
        context TEXT,
        native_session_id TEXT,
        paused_by TEXT,
        attached_at TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (run_id, session_id),
        UNIQUE (session_id)
    );
INSERT INTO "run_sessions" VALUES('2809a4f6bb1a','old-s','executor',NULL,NULL,'run','2026-12-17 01:34:26');
CREATE TABLE runs (
        run_id TEXT PRIMARY KEY,
        program_ref TEXT NOT NULL,
        format TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'running',
        kind TEXT NOT NULL DEFAULT 'workflow',
        work_dir TEXT,
        labels TEXT NOT NULL DEFAULT '{}',
        params TEXT NOT NULL DEFAULT '{}',
        max_parallel INTEGER,
        pause_reason TEXT,
        error TEXT,
        created_at TEXT NOT NULL,
        finished_at TEXT,
        reopened_at TEXT
    );
INSERT INTO "runs" VALUES('2809a4f6bb1a','compat/demo','fake@1','paused','workflow',NULL,'{}','{}',NULL,'user',NULL,'2026-12-17T01:34:26.081900+00:00',NULL,NULL);
INSERT INTO "runs" VALUES('711054eba610','compat/demo','fake@1','completed','workflow',NULL,'{}','{}',NULL,NULL,NULL,'2026-12-17T01:34:26.084828+00:00','2026-12-17T01:34:26.085048+00:00',NULL);
INSERT INTO "runs" VALUES('c6e106a7e41b','compat/demo','fake@1','failed','workflow',NULL,'{}','{}',NULL,NULL,NULL,'2026-12-17T01:34:26.085202+00:00','2026-12-17T01:34:26.085414+00:00',NULL);
INSERT INTO "runs" VALUES('525e162a8983','compat/demo','fake@1','running','workflow',NULL,'{}','{}',NULL,NULL,NULL,'2026-12-17T01:34:26.085561+00:00',NULL,NULL);
INSERT INTO "runs" VALUES('12954f695a83','compat/demo','fake@1','pending','workflow',NULL,'{}','{}',NULL,NULL,NULL,'2026-12-17T01:34:26.085766+00:00',NULL,NULL);
CREATE TABLE scope_checkpoints (
        checkpoint_id TEXT PRIMARY KEY,
        scope_id TEXT NOT NULL,
        scope_kind TEXT NOT NULL,
        parent_scope_id TEXT,
        scope_epoch INTEGER NOT NULL,
        root_epoch INTEGER NOT NULL,
        trigger TEXT NOT NULL,
        barrier_quality TEXT NOT NULL,
        workspace_branch TEXT,
        workspace_commit TEXT,
        integration_commit TEXT,
        dispatch_anchor TEXT,
        child_session_map TEXT,
        claims TEXT,
        orchestration_state_ref TEXT,
        created_at TEXT NOT NULL,
        file_count INTEGER DEFAULT 0,
        byte_size INTEGER DEFAULT 0,
        status TEXT DEFAULT 'ok'
    );
CREATE TABLE scopes (
        root_scope_id          TEXT NOT NULL,
        scope_id               TEXT NOT NULL,
        parent_scope_id        TEXT,
        scope_kind             TEXT NOT NULL,
        workspace_ref          TEXT,
        scope_base_commit      TEXT,
        integration_base_commit TEXT,
        scope_epoch            INTEGER NOT NULL,
        root_epoch             INTEGER NOT NULL,
        gate_state             TEXT NOT NULL,
        state                  TEXT NOT NULL,
        owner_ref              TEXT,
        abandon_op_id          TEXT,
        created_at             TEXT NOT NULL,
        seq                    INTEGER NOT NULL,
        PRIMARY KEY (root_scope_id, scope_id)
    );
CREATE TABLE sessions (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'worker',
        state TEXT NOT NULL DEFAULT 'idle',
        loop_status TEXT NOT NULL DEFAULT 'yes',
        stop_reason TEXT,
        loop_hold TEXT,
        config_json TEXT NOT NULL,
        native_session_id TEXT,
        created_at TEXT NOT NULL,
        last_activity TEXT NOT NULL,
        current_iteration INTEGER DEFAULT 0,
        birth_handoff_doc TEXT,
        result TEXT DEFAULT 'fail',
        last_error TEXT,
        plugin_metadata TEXT,
        final_loop_status TEXT,
        last_stop_reason TEXT,
        retry_count INTEGER DEFAULT 0
    );
CREATE INDEX idx_events_session ON events (session_id, iteration)
;
CREATE INDEX idx_events_run ON events (run_id)
;
CREATE INDEX idx_run_events_run ON run_events (run_id, id)
;
CREATE INDEX idx_rds_hist ON run_driver_snapshots (run_id, seq);
CREATE INDEX idx_scope_checkpoints_scope
    ON scope_checkpoints (scope_id, created_at)
;
CREATE INDEX idx_run_sessions_native ON run_sessions (native_session_id);
DELETE FROM "sqlite_sequence";
COMMIT;
