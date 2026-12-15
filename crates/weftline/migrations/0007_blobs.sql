-- User-uploaded image blobs referenced by `input` image parts.
CREATE TABLE blobs (
    id TEXT PRIMARY KEY,
    plugin TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    size INTEGER NOT NULL,
    data BLOB NOT NULL,
    created_at TEXT NOT NULL,
    used INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX idx_blobs_plugin_unused ON blobs(plugin, created_at) WHERE used = 0;
