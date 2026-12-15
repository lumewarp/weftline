-- Store token usage per turn for model.completed and future hooks.
ALTER TABLE turns ADD COLUMN usage_json TEXT;

-- Allow events that are not tied to a single run (e.g. session.reset).
CREATE TABLE events_new (
    cursor INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    time TEXT NOT NULL,
    agent TEXT NOT NULL,
    session TEXT NOT NULL,
    run_id TEXT REFERENCES runs(id),
    origin_plugin TEXT NOT NULL,
    data_json TEXT NOT NULL
);

INSERT INTO events_new (cursor, kind, time, agent, session, run_id, origin_plugin, data_json)
SELECT cursor, kind, time, agent, session, run_id, origin_plugin, data_json
FROM events;

-- Keep AUTOINCREMENT continuity above any cursor ever used, even if rows were removed.
UPDATE sqlite_sequence
SET seq = (
    SELECT MAX(seq) FROM sqlite_sequence WHERE name IN ('events', 'events_new')
)
WHERE name = 'events_new';

INSERT INTO sqlite_sequence (name, seq)
SELECT 'events_new', seq
FROM sqlite_sequence
WHERE name = 'events'
  AND NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'events_new');

DROP TABLE events;
ALTER TABLE events_new RENAME TO events;

CREATE INDEX idx_events_run_id ON events(run_id);
CREATE INDEX idx_events_terminal ON events(run_id)
    WHERE kind IN ('run.completed', 'run.failed', 'run.cancelled');

CREATE TRIGGER trg_no_event_after_terminal
BEFORE INSERT ON events
WHEN NEW.run_id IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'cannot append event after terminal event for run')
    WHERE EXISTS (
        SELECT 1 FROM events
        WHERE run_id = NEW.run_id
          AND kind IN ('run.completed', 'run.failed', 'run.cancelled')
    );
END;
