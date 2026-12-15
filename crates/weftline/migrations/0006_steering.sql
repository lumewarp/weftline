-- Messages steered into an active run via `when_busy: "steer"`.
CREATE TABLE steered_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES runs(id),
    plugin TEXT NOT NULL,
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    input_json TEXT NOT NULL,
    metadata_json TEXT,
    delivered_turn INTEGER,
    UNIQUE (plugin, request_id)
);

CREATE INDEX idx_steered_messages_run_id ON steered_messages(run_id, id);
