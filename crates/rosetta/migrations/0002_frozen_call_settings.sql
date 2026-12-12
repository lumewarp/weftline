-- What a call was prepared with. The configuration may change before it runs
-- or before it is picked up again.
ALTER TABLE tool_calls ADD COLUMN frozen_bound_json TEXT;
ALTER TABLE tool_calls ADD COLUMN replay_safe INTEGER NOT NULL DEFAULT 0;

-- Keeps trg_no_event_after_terminal from reading every event of the run.
CREATE INDEX idx_events_terminal ON events(run_id)
    WHERE kind IN ('run.completed', 'run.failed', 'run.cancelled');
