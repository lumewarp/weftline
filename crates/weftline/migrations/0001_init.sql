-- Weftline SQLite Store initial schema.

CREATE TABLE sessions (
    plugin TEXT NOT NULL,
    name TEXT NOT NULL,
    reset_after_seq INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (plugin, name)
);

CREATE TABLE runs (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    plugin TEXT NOT NULL,
    agent TEXT NOT NULL,
    session_name TEXT NOT NULL,
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    input_json TEXT NOT NULL,
    context_json TEXT NOT NULL,
    metadata_json TEXT,
    status TEXT NOT NULL,
    injections_json TEXT,
    before_done INTEGER NOT NULL DEFAULT 0,
    final_text TEXT,
    error_json TEXT,
    UNIQUE (plugin, request_id),
    FOREIGN KEY (plugin, session_name) REFERENCES sessions(plugin, name)
);

CREATE INDEX idx_runs_session_seq ON runs(plugin, session_name, seq);
CREATE INDEX idx_runs_status ON runs(status);

CREATE TABLE run_context (
    run_id TEXT NOT NULL REFERENCES runs(id),
    key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    PRIMARY KEY (run_id, key)
);

CREATE INDEX idx_run_context_kv ON run_context(key, value_json);

CREATE TABLE turns (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES runs(id),
    turn_number INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    text TEXT,
    reasoning TEXT,
    UNIQUE (run_id, turn_number)
);

CREATE TABLE tool_calls (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id),
    turn_number INTEGER NOT NULL,
    position INTEGER NOT NULL,
    wire_name TEXT NOT NULL,
    raw_arguments TEXT NOT NULL,
    status TEXT NOT NULL,
    frozen_arguments_json TEXT,
    result_outcome TEXT,
    result_text TEXT,
    FOREIGN KEY (run_id, turn_number) REFERENCES turns(run_id, turn_number)
);

CREATE INDEX idx_tool_calls_run_turn_pos ON tool_calls(run_id, turn_number, position);

CREATE TABLE hooks (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id),
    call_id TEXT REFERENCES tool_calls(id),
    plugin TEXT NOT NULL,
    point TEXT NOT NULL,
    mode TEXT NOT NULL,
    state TEXT NOT NULL,
    expires_at TEXT,
    decision_json TEXT,
    resolved_by TEXT
);

CREATE UNIQUE INDEX idx_hooks_slot
    ON hooks(run_id, COALESCE(call_id, ''), plugin, point, mode);
CREATE INDEX idx_hooks_suspended_expiry
    ON hooks(expires_at)
    WHERE state = 'suspended';
CREATE INDEX idx_hooks_run_id ON hooks(run_id);

CREATE TABLE events (
    cursor INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    time TEXT NOT NULL,
    agent TEXT NOT NULL,
    session TEXT NOT NULL,
    run_id TEXT NOT NULL REFERENCES runs(id),
    origin_plugin TEXT NOT NULL,
    data_json TEXT NOT NULL
);

CREATE INDEX idx_events_run_id ON events(run_id);

CREATE TRIGGER trg_no_event_after_terminal
BEFORE INSERT ON events
BEGIN
    SELECT RAISE(ABORT, 'cannot append event after terminal event for run')
    WHERE EXISTS (
        SELECT 1 FROM events
        WHERE run_id = NEW.run_id
          AND kind IN ('run.completed', 'run.failed', 'run.cancelled')
    );
END;

CREATE TABLE subscriptions (
    plugin TEXT NOT NULL,
    name TEXT NOT NULL,
    filter TEXT NOT NULL,
    acked_cursor INTEGER NOT NULL,
    PRIMARY KEY (plugin, name)
);
