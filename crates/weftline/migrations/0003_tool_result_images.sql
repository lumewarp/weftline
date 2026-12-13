-- Images returned by MCP tools, kept for the current run's LLM requests.
CREATE TABLE tool_result_images (
    call_id TEXT NOT NULL REFERENCES tool_calls(id),
    position INTEGER NOT NULL,
    mime_type TEXT NOT NULL,
    data BLOB NOT NULL,
    PRIMARY KEY (call_id, position)
);
