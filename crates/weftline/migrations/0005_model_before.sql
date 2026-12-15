-- Store per-session conversation replacement produced by model.before hooks.
ALTER TABLE sessions ADD COLUMN replacement_through_message_id TEXT;
ALTER TABLE sessions ADD COLUMN replacement_through_run_seq INTEGER;
ALTER TABLE sessions ADD COLUMN replacement_through_turn_number INTEGER;
ALTER TABLE sessions ADD COLUMN replacement_text TEXT;

-- Distinguish per-turn model.before hook slots by turn number and reason.
ALTER TABLE hooks ADD COLUMN turn_number INTEGER;
ALTER TABLE hooks ADD COLUMN reason TEXT;

DROP INDEX idx_hooks_slot;
CREATE UNIQUE INDEX idx_hooks_slot
    ON hooks(
        run_id,
        COALESCE(call_id, ''),
        COALESCE(turn_number, 0),
        COALESCE(reason, ''),
        plugin,
        point,
        mode
    );
