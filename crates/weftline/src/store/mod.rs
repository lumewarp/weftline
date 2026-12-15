//! SQLite implementation of [`crate::ports::Store`].

mod codec;

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use serde_json::{Value, json};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{QueryBuilder, Row, Sqlite, SqliteConnection, SqlitePool, Transaction};
use tokio::sync::watch;

use crate::fault;
use crate::ports::{
    CancelRun, CreateRun, OpenSubscription, ResetSession, ResolveHook, SteerPolicy, Store,
    StoreError, StoreResult, SuspendHook, UploadBlob,
};
use crate::settings::{PerContextLimit, Replay};
use crate::types::{
    BLOB_TTL_SECS, BlobId, BlobMeta, CallId, ChatReply, Context, Cursor, Event, EventBatch,
    EventFilter, EventType, HookDecision, HookId, HookMode, HookRecord, HookSlot, HookState,
    Injections, InputPart, JsonObject, MAX_PENDING_STEERED, MAX_UNUSED_BLOB_BYTES_PER_PLUGIN,
    MessageId, NewRun, PastRun, QualifiedTool, Run, RunError, RunId, RunState, RunStatus, RunView,
    SessionKey, SessionReplacement, SteeredMessage, SubscribeFrom, Timestamp, ToolCall,
    ToolCallStatus, ToolImage, ToolImageMeta, ToolResult, Turn, Usage, WhenBusy,
};

use codec::{
    corrupt_err, db_err, format_timestamp, from_json, hook_mode_str, hook_point_str,
    parse_event_type, parse_run_status, parse_timestamp, parse_tool_call_status,
    parse_tool_outcome, to_json, tool_outcome_str,
};

const BUSY_TIMEOUT: Duration = Duration::from_secs(30);
const READ_POOL_SIZE: u32 = 8;

/// SQLite-backed durable event log and run state store.
#[derive(Clone, Debug)]
pub struct SqliteStore {
    writer: SqlitePool,
    readers: SqlitePool,
    cursor_tx: watch::Sender<Cursor>,
}

impl SqliteStore {
    /// Opens (or creates) the SQLite database at `path`, applies embedded
    /// migrations, and initializes the cursor watch channel.
    pub async fn open(path: &Path) -> StoreResult<Self> {
        let write_opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .foreign_keys(true)
            .busy_timeout(BUSY_TIMEOUT);

        let writer = SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .connect_with(write_opts)
            .await
            .map_err(db_err)?;

        sqlx::migrate!("./migrations")
            .run(&writer)
            .await
            .map_err(db_err)?;

        // Clean up expired unused blobs on startup (no extra background task).
        let cutoff = format_timestamp(Utc::now() - chrono::Duration::seconds(BLOB_TTL_SECS));
        sqlx::query("DELETE FROM blobs WHERE used = 0 AND created_at <= ?1")
            .bind(cutoff)
            .execute(&writer)
            .await
            .map_err(db_err)?;

        let read_opts = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .foreign_keys(true)
            .busy_timeout(BUSY_TIMEOUT);

        let readers = SqlitePoolOptions::new()
            .max_connections(READ_POOL_SIZE)
            .connect_with(read_opts)
            .await
            .map_err(db_err)?;

        let latest_cursor: Cursor =
            sqlx::query_scalar("SELECT COALESCE(MAX(cursor), 0) FROM events")
                .fetch_one(&readers)
                .await
                .map_err(db_err)?;

        let (cursor_tx, _rx) = watch::channel(latest_cursor);

        Ok(Self {
            writer,
            readers,
            cursor_tx,
        })
    }

    async fn begin_write(&self) -> StoreResult<Transaction<'_, Sqlite>> {
        self.writer
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)
    }

    fn publish_cursor(&self, cursor: Cursor) {
        self.cursor_tx.send_if_modified(|current| {
            if cursor > *current {
                *current = cursor;
                true
            } else {
                false
            }
        });
    }
}

async fn append_event(
    tx: &mut Transaction<'_, Sqlite>,
    kind: EventType,
    agent: &str,
    plugin: &str,
    session_name: &str,
    run_id: Option<&RunId>,
    data: &Value,
) -> StoreResult<Cursor> {
    let now = format_timestamp(Utc::now());
    let session = format!("{plugin}/{session_name}");
    let data_json = to_json(data)?;
    let result = sqlx::query(
        "INSERT INTO events (kind, time, agent, session, run_id, origin_plugin, data_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )
    .bind(kind.as_str())
    .bind(now)
    .bind(agent)
    .bind(session)
    .bind(run_id.map(RunId::as_str))
    .bind(plugin)
    .bind(data_json)
    .execute(&mut **tx)
    .await
    .map_err(db_err)?;
    Ok(result.last_insert_rowid())
}

async fn close_open_hooks(
    tx: &mut Transaction<'_, Sqlite>,
    run_id: &RunId,
    reason: &str,
) -> StoreResult<()> {
    let decision_json = to_json(&HookDecision::Block {
        reason: reason.to_owned(),
    })?;
    sqlx::query(
        "UPDATE hooks \
         SET state = 'resolved', decision_json = ?1, expires_at = NULL \
         WHERE run_id = ?2 AND state != 'resolved'",
    )
    .bind(decision_json)
    .bind(run_id.as_str())
    .execute(&mut **tx)
    .await
    .map_err(db_err)?;
    Ok(())
}

/// Gives every open call a result when its run ends early. A call that had
/// started also gets its event: subscribers must learn that it may have taken
/// effect.
async fn finalize_unfinished_calls(
    tx: &mut Transaction<'_, Sqlite>,
    agent: &str,
    plugin: &str,
    session_name: &str,
    run_id: &RunId,
) -> StoreResult<()> {
    const INTERRUPTED: &str = "tool execution interrupted; outcome unknown";

    sqlx::query(
        "UPDATE tool_calls \
         SET status = 'done', result_outcome = 'cancelled', result_text = 'cancelled' \
         WHERE run_id = ?1 AND status = 'pending'",
    )
    .bind(run_id.as_str())
    .execute(&mut **tx)
    .await
    .map_err(db_err)?;

    let started = sqlx::query(
        "SELECT c.id, c.turn_number, json_extract(e.data_json, '$.tool') AS tool \
         FROM tool_calls c \
         JOIN events e ON e.run_id = c.run_id AND e.kind = 'tool.started' \
              AND json_extract(e.data_json, '$.call_id') = c.id \
         WHERE c.run_id = ?1 AND c.status = 'started' \
         ORDER BY c.turn_number, c.position",
    )
    .bind(run_id.as_str())
    .fetch_all(&mut **tx)
    .await
    .map_err(db_err)?;

    for row in started {
        let call_id: String = row.try_get("id").map_err(db_err)?;
        let turn: i64 = row.try_get("turn_number").map_err(db_err)?;
        let tool: String = row.try_get("tool").map_err(db_err)?;
        sqlx::query(
            "UPDATE tool_calls \
             SET status = 'done', result_outcome = 'unknown', result_text = ?1 \
             WHERE id = ?2",
        )
        .bind(INTERRUPTED)
        .bind(&call_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;
        append_event(
            tx,
            EventType::ToolCompleted,
            agent,
            plugin,
            session_name,
            Some(run_id),
            &json!({
                "call_id": call_id,
                "turn": turn,
                "tool": tool,
                "outcome": crate::types::ToolOutcome::Unknown,
                "text": INTERRUPTED,
            }),
        )
        .await?;
    }

    Ok(())
}

async fn load_turns_for_run(conn: &mut SqliteConnection, run_id: &str) -> StoreResult<Vec<Turn>> {
    let turn_rows = sqlx::query(
        "SELECT turn_number, message_id, text, reasoning, usage_json \
         FROM turns \
         WHERE run_id = ?1 \
         ORDER BY turn_number ASC",
    )
    .bind(run_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    if turn_rows.is_empty() {
        return Ok(Vec::new());
    }

    let call_rows = sqlx::query(
        "SELECT id, turn_number, wire_name, raw_arguments, status, \
                frozen_arguments_json, frozen_bound_json, replay_safe, \
                result_outcome, result_text \
         FROM tool_calls \
         WHERE run_id = ?1 \
         ORDER BY turn_number ASC, position ASC",
    )
    .bind(run_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut calls_by_turn: BTreeMap<u32, Vec<ToolCall>> = BTreeMap::new();
    for row in call_rows {
        let turn_num_i64: i64 = row.try_get("turn_number").map_err(db_err)?;
        let turn_num = u32::try_from(turn_num_i64)
            .map_err(|_| corrupt_err(format!("invalid turn_number: {turn_num_i64}")))?;
        let id: String = row.try_get("id").map_err(db_err)?;
        let wire_name: String = row.try_get("wire_name").map_err(db_err)?;
        let raw_arguments: String = row.try_get("raw_arguments").map_err(db_err)?;
        let status_str: String = row.try_get("status").map_err(db_err)?;
        let status = parse_tool_call_status(&status_str)?;
        let frozen_json: Option<String> = row.try_get("frozen_arguments_json").map_err(db_err)?;
        let frozen_arguments: Option<JsonObject> =
            frozen_json.as_deref().map(from_json).transpose()?;
        let bound_json: Option<String> = row.try_get("frozen_bound_json").map_err(db_err)?;
        let frozen_bound: Option<JsonObject> = bound_json.as_deref().map(from_json).transpose()?;
        let replay_safe: bool = row.try_get("replay_safe").map_err(db_err)?;
        let outcome_str: Option<String> = row.try_get("result_outcome").map_err(db_err)?;
        let result_text: Option<String> = row.try_get("result_text").map_err(db_err)?;
        let result = match (status, outcome_str, result_text) {
            (ToolCallStatus::Done, Some(outcome), Some(text)) => {
                Some(ToolResult::text(parse_tool_outcome(&outcome)?, text))
            }
            (ToolCallStatus::Done, _, _) => {
                return Err(corrupt_err(format!(
                    "done tool call {id} is missing result"
                )));
            }
            (_, None, None) => None,
            _ => {
                return Err(corrupt_err(format!(
                    "unfinished tool call {id} has unexpected result"
                )));
            }
        };

        calls_by_turn.entry(turn_num).or_default().push(ToolCall {
            id: CallId(id),
            wire_name,
            raw_arguments,
            status,
            frozen_arguments,
            frozen_bound,
            replay_safe,
            result,
        });
    }

    let mut turns = Vec::with_capacity(turn_rows.len());
    for row in turn_rows {
        let turn_num_i64: i64 = row.try_get("turn_number").map_err(db_err)?;
        let number = u32::try_from(turn_num_i64)
            .map_err(|_| corrupt_err(format!("invalid turn_number: {turn_num_i64}")))?;
        let message_id: String = row.try_get("message_id").map_err(db_err)?;
        let text: Option<String> = row.try_get("text").map_err(db_err)?;
        let reasoning: Option<String> = row.try_get("reasoning").map_err(db_err)?;
        let usage_json: Option<String> = row.try_get("usage_json").map_err(db_err)?;
        let usage: Option<Usage> = usage_json.as_deref().map(from_json).transpose()?;
        let calls = calls_by_turn.remove(&number).unwrap_or_default();

        turns.push(Turn {
            number,
            message_id: MessageId(message_id),
            text,
            reasoning,
            calls,
            usage,
        });
    }

    Ok(turns)
}

async fn load_steered_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> StoreResult<Vec<SteeredMessage>> {
    let rows = sqlx::query(
        "SELECT id, request_id, input_json, delivered_turn \
         FROM steered_messages \
         WHERE run_id = ?1 \
         ORDER BY id ASC",
    )
    .bind(run_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut messages = Vec::with_capacity(rows.len());
    for row in rows {
        let id: i64 = row.try_get("id").map_err(db_err)?;
        let request_id: String = row.try_get("request_id").map_err(db_err)?;
        let input_json: String = row.try_get("input_json").map_err(db_err)?;
        let delivered_i64: Option<i64> = row.try_get("delivered_turn").map_err(db_err)?;
        let delivered_turn = delivered_i64
            .map(|n| {
                u32::try_from(n).map_err(|_| corrupt_err(format!("invalid delivered_turn: {n}")))
            })
            .transpose()?;
        let input: Vec<InputPart> = from_json(&input_json)?;
        messages.push(SteeredMessage {
            id,
            request_id,
            input,
            delivered_turn,
        });
    }
    Ok(messages)
}

#[async_trait]
impl Store for SqliteStore {
    async fn create_run(
        &self,
        new: NewRun,
        queue_max: usize,
        per_context: &[PerContextLimit],
        steer: Option<SteerPolicy>,
    ) -> StoreResult<CreateRun> {
        let mut tx = self.begin_write().await?;

        // 1. Check request_id (idempotency across runs and steered messages).
        let existing_run = sqlx::query(
            "SELECT id, fingerprint, status FROM runs WHERE plugin = ?1 AND request_id = ?2",
        )
        .bind(&new.plugin)
        .bind(&new.request_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        if let Some(row) = existing_run {
            let stored_fp: String = row.try_get("fingerprint").map_err(db_err)?;
            if stored_fp == new.fingerprint {
                let id: String = row.try_get("id").map_err(db_err)?;
                let status_str: String = row.try_get("status").map_err(db_err)?;
                let status = parse_run_status(&status_str)?;
                return Ok(CreateRun::Duplicate {
                    run_id: RunId(id),
                    status,
                    steered: (new.when_busy == WhenBusy::Steer).then_some(false),
                });
            }
            return Ok(CreateRun::Conflict);
        }

        let existing_steered = sqlx::query(
            "SELECT sm.run_id, sm.fingerprint, r.status \
             FROM steered_messages sm \
             JOIN runs r ON r.id = sm.run_id \
             WHERE sm.plugin = ?1 AND sm.request_id = ?2",
        )
        .bind(&new.plugin)
        .bind(&new.request_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        if let Some(row) = existing_steered {
            let stored_fp: String = row.try_get("fingerprint").map_err(db_err)?;
            if stored_fp == new.fingerprint {
                let run_id: String = row.try_get("run_id").map_err(db_err)?;
                let status_str: String = row.try_get("status").map_err(db_err)?;
                let status = parse_run_status(&status_str)?;
                return Ok(CreateRun::Duplicate {
                    run_id: RunId(run_id),
                    status,
                    steered: Some(true),
                });
            }
            return Ok(CreateRun::Conflict);
        }

        // 1a. Validate any referenced image blobs (ownership + expiry) and model vision
        // AFTER request_id deduplication so retries of accepted requests always succeed.
        let mut blob_ids: Vec<&BlobId> = Vec::new();
        for part in &new.input {
            if let InputPart::Image { blob_id } = part
                && !blob_ids.contains(&blob_id)
            {
                blob_ids.push(blob_id);
            }
        }
        if !blob_ids.is_empty() {
            let cutoff = format_timestamp(Utc::now() - chrono::Duration::seconds(BLOB_TTL_SECS));
            for blob_id in &blob_ids {
                let row = sqlx::query("SELECT plugin, used, created_at FROM blobs WHERE id = ?1")
                    .bind(blob_id.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                let Some(row) = row else {
                    return Ok(CreateRun::BlobNotFound);
                };
                let owner: String = row.try_get("plugin").map_err(db_err)?;
                let used: i64 = row.try_get("used").map_err(db_err)?;
                let created_at: String = row.try_get("created_at").map_err(db_err)?;
                if owner != new.plugin || (used == 0 && created_at <= cutoff) {
                    return Ok(CreateRun::BlobNotFound);
                }
            }
            if !steer.is_some_and(|policy| policy.model_vision) {
                return Ok(CreateRun::VisionDisabled);
            }
        }

        // 1b. Try steering into an active run when `when_busy: "steer"`.
        if new.when_busy == WhenBusy::Steer
            && let (Some(session_name), Some(policy)) = (new.session.as_deref(), steer)
            && !policy.has_run_before_gate
        {
            let active = sqlx::query(
                "SELECT id, agent, status, context_json \
                 FROM runs \
                 WHERE plugin = ?1 AND session_name = ?2 \
                   AND status IN ('running', 'suspended', 'resuming', 'cancelling') \
                 ORDER BY seq DESC \
                 LIMIT 1",
            )
            .bind(&new.plugin)
            .bind(session_name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

            if let Some(row) = active {
                let active_id = RunId(row.try_get::<String, _>("id").map_err(db_err)?);
                let active_agent: String = row.try_get("agent").map_err(db_err)?;
                let active_status =
                    parse_run_status(&row.try_get::<String, _>("status").map_err(db_err)?)?;
                let active_context_json: String = row.try_get("context_json").map_err(db_err)?;
                let active_context: Context = from_json(&active_context_json)?;

                let status_ok = matches!(
                    active_status,
                    RunStatus::Running | RunStatus::Suspended | RunStatus::Resuming
                );
                if status_ok && active_agent == new.agent && active_context == new.context {
                    let stored_turns: i64 =
                        sqlx::query_scalar("SELECT COUNT(*) FROM turns WHERE run_id = ?1")
                            .bind(active_id.as_str())
                            .fetch_one(&mut *tx)
                            .await
                            .map_err(db_err)?;
                    let stored_turns_u64 = u64::try_from(stored_turns).unwrap_or(u64::MAX);
                    if stored_turns_u64.saturating_add(2) <= u64::from(policy.max_turns) {
                        let pending_count: i64 = sqlx::query_scalar(
                            "SELECT COUNT(*) FROM steered_messages \
                             WHERE run_id = ?1 AND delivered_turn IS NULL",
                        )
                        .bind(active_id.as_str())
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(db_err)?;
                        if usize::try_from(pending_count).unwrap_or(usize::MAX)
                            >= MAX_PENDING_STEERED
                        {
                            return Ok(CreateRun::Overloaded);
                        }

                        let input_json = to_json(&new.input)?;
                        let metadata_json = new.metadata.as_ref().map(to_json).transpose()?;
                        sqlx::query(
                            "INSERT INTO steered_messages \
                             (run_id, plugin, request_id, fingerprint, input_json, metadata_json, delivered_turn) \
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL)",
                        )
                        .bind(active_id.as_str())
                        .bind(&new.plugin)
                        .bind(&new.request_id)
                        .bind(&new.fingerprint)
                        .bind(input_json)
                        .bind(metadata_json)
                        .execute(&mut *tx)
                        .await
                        .map_err(db_err)?;

                        for blob_id in &blob_ids {
                            sqlx::query("UPDATE blobs SET used = 1 WHERE id = ?1 AND plugin = ?2")
                                .bind(blob_id.as_str())
                                .bind(&new.plugin)
                                .execute(&mut *tx)
                                .await
                                .map_err(db_err)?;
                        }

                        fault::point("steer_run.before_commit");
                        tx.commit().await.map_err(db_err)?;
                        fault::point("steer_run.after_commit");
                        return Ok(CreateRun::Steered {
                            run_id: active_id,
                            status: active_status,
                        });
                    }
                }
            }
        }

        // Resolve session name (generated names must not collide with plugin-chosen ones).
        let session_name = match new.session {
            Some(name) => name,
            None => loop {
                let candidate = format!("_core_{}", uuid::Uuid::now_v7().simple());
                let exists: Option<i64> = sqlx::query_scalar(
                    "SELECT 1 FROM sessions WHERE plugin = ?1 AND name = ?2 LIMIT 1",
                )
                .bind(&new.plugin)
                .bind(&candidate)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
                if exists.is_none() {
                    break candidate;
                }
            },
        };

        // 2. Check busy (only for WhenBusy::Reject).
        if new.when_busy == WhenBusy::Reject {
            let has_active: Option<i64> = sqlx::query_scalar(
                "SELECT 1 FROM runs \
                 WHERE plugin = ?1 AND session_name = ?2 \
                   AND status NOT IN ('completed', 'failed', 'cancelled') \
                 LIMIT 1",
            )
            .bind(&new.plugin)
            .bind(&session_name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

            if has_active.is_some() {
                return Ok(CreateRun::Busy);
            }
        }

        // 3. Check queue limits: global queue_max and per_context queued limits.
        let queued_total: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM runs WHERE status = 'queued'")
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        if usize::try_from(queued_total).unwrap_or(usize::MAX) >= queue_max {
            return Ok(CreateRun::Overloaded);
        }

        for limit in per_context {
            if let Some(val) = new.context.get(&limit.key) {
                let val_json = to_json(val)?;
                let queued_for_val: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) \
                     FROM runs r \
                     JOIN run_context rc ON rc.run_id = r.id \
                     WHERE r.status = 'queued' AND rc.key = ?1 AND rc.value_json = ?2",
                )
                .bind(&limit.key.0)
                .bind(&val_json)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
                if usize::try_from(queued_for_val).unwrap_or(usize::MAX) >= limit.queued {
                    return Ok(CreateRun::Overloaded);
                }
            }
        }

        // 4. Persist session, run, context index, and run.queued event.
        sqlx::query(
            "INSERT OR IGNORE INTO sessions (plugin, name, reset_after_seq) VALUES (?1, ?2, 0)",
        )
        .bind(&new.plugin)
        .bind(&session_name)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let run_id = RunId::generate();
        let input_json = to_json(&new.input)?;
        let context_json = to_json(&new.context)?;
        let metadata_json = new.metadata.as_ref().map(to_json).transpose()?;

        let insert_res = sqlx::query(
            "INSERT INTO runs \
             (id, plugin, agent, session_name, request_id, fingerprint, \
              input_json, context_json, metadata_json, status) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'queued')",
        )
        .bind(run_id.as_str())
        .bind(&new.plugin)
        .bind(&new.agent)
        .bind(&session_name)
        .bind(&new.request_id)
        .bind(&new.fingerprint)
        .bind(input_json)
        .bind(context_json)
        .bind(metadata_json)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let seq = insert_res.last_insert_rowid();

        for (k, v) in &new.context {
            let val_json = to_json(v)?;
            sqlx::query("INSERT INTO run_context (run_id, key, value_json) VALUES (?1, ?2, ?3)")
                .bind(run_id.as_str())
                .bind(&k.0)
                .bind(val_json)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }

        let cursor = append_event(
            &mut tx,
            EventType::RunQueued,
            &new.agent,
            &new.plugin,
            &session_name,
            Some(&run_id),
            &json!({}),
        )
        .await?;

        for blob_id in &blob_ids {
            sqlx::query("UPDATE blobs SET used = 1 WHERE id = ?1 AND plugin = ?2")
                .bind(blob_id.as_str())
                .bind(&new.plugin)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }

        fault::point("create_run.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("create_run.after_commit");
        self.publish_cursor(cursor);

        Ok(CreateRun::Created(Run {
            id: run_id,
            seq,
            agent: new.agent,
            session: SessionKey {
                plugin: new.plugin,
                name: session_name,
            },
            input: new.input,
            context: new.context,
            status: RunStatus::Queued,
        }))
    }

    async fn deliver_steered(&self, run_id: &RunId, turn: u32) -> StoreResult<Vec<SteeredMessage>> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query("SELECT status, agent, plugin, session_name FROM runs WHERE id = ?1")
            .bind(run_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };
        let status = parse_run_status(&row.try_get::<String, _>("status").map_err(db_err)?)?;
        if status != RunStatus::Running {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        let pending_rows = sqlx::query(
            "SELECT id, request_id, input_json \
             FROM steered_messages \
             WHERE run_id = ?1 AND delivered_turn IS NULL \
             ORDER BY id ASC",
        )
        .bind(run_id.as_str())
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;

        if pending_rows.is_empty() {
            return Ok(Vec::new());
        }

        let agent: String = row.try_get("agent").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;

        let mut delivered = Vec::with_capacity(pending_rows.len());
        let mut last_cursor = 0i64;

        for prow in pending_rows {
            let id: i64 = prow.try_get("id").map_err(db_err)?;
            let request_id: String = prow.try_get("request_id").map_err(db_err)?;
            let input_json: String = prow.try_get("input_json").map_err(db_err)?;
            let input: Vec<InputPart> = from_json(&input_json)?;

            sqlx::query("UPDATE steered_messages SET delivered_turn = ?1 WHERE id = ?2")
                .bind(i64::from(turn))
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;

            last_cursor = append_event(
                &mut tx,
                EventType::RunSteered,
                &agent,
                &plugin,
                &session_name,
                Some(run_id),
                &json!({
                    "request_id": request_id,
                    "turn": turn,
                }),
            )
            .await?;

            delivered.push(SteeredMessage {
                id,
                request_id,
                input,
                delivered_turn: Some(turn),
            });
        }

        fault::point("deliver_steered.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("deliver_steered.after_commit");
        self.publish_cursor(last_cursor);
        Ok(delivered)
    }

    async fn request_cancel(&self, plugin: &str, run_id: &RunId) -> StoreResult<CancelRun> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query("SELECT plugin, agent, session_name, status FROM runs WHERE id = ?1")
            .bind(run_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let Some(row) = row else {
            return Ok(CancelRun::NotFound);
        };

        let owner: String = row.try_get("plugin").map_err(db_err)?;
        if owner != plugin {
            return Ok(CancelRun::NotFound);
        }

        let agent: String = row.try_get("agent").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;
        let status_str: String = row.try_get("status").map_err(db_err)?;
        let status = parse_run_status(&status_str)?;

        match status {
            RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled => {
                Ok(CancelRun::AlreadyFinished(status))
            }
            RunStatus::Cancelling => Ok(CancelRun::Cancelling),
            RunStatus::Running => {
                sqlx::query("UPDATE runs SET status = 'cancelling' WHERE id = ?1")
                    .bind(run_id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                tx.commit().await.map_err(db_err)?;
                Ok(CancelRun::Cancelling)
            }
            RunStatus::Queued | RunStatus::Suspended | RunStatus::Resuming => {
                close_open_hooks(&mut tx, run_id, "run cancelled").await?;
                finalize_unfinished_calls(&mut tx, &agent, &owner, &session_name, run_id).await?;
                sqlx::query("UPDATE runs SET status = 'cancelled' WHERE id = ?1")
                    .bind(run_id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                let cursor = append_event(
                    &mut tx,
                    EventType::RunCancelled,
                    &agent,
                    &owner,
                    &session_name,
                    Some(run_id),
                    &json!({}),
                )
                .await?;
                tx.commit().await.map_err(db_err)?;
                self.publish_cursor(cursor);
                Ok(CancelRun::Cancelled)
            }
        }
    }

    async fn get_run(&self, plugin: &str, run_id: &RunId) -> StoreResult<Option<RunView>> {
        let row = sqlx::query(
            "SELECT id, status, agent, plugin, session_name, final_text, error_json \
             FROM runs \
             WHERE id = ?1 AND plugin = ?2",
        )
        .bind(run_id.as_str())
        .bind(plugin)
        .fetch_optional(&self.readers)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Ok(None);
        };

        let id: String = row.try_get("id").map_err(db_err)?;
        let status_str: String = row.try_get("status").map_err(db_err)?;
        let status = parse_run_status(&status_str)?;
        let agent: String = row.try_get("agent").map_err(db_err)?;
        let owner: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;
        let text: Option<String> = row.try_get("final_text").map_err(db_err)?;
        let error_json: Option<String> = row.try_get("error_json").map_err(db_err)?;
        let error: Option<RunError> = error_json.as_deref().map(from_json).transpose()?;

        Ok(Some(RunView {
            run_id: RunId(id),
            status,
            agent,
            session: format!("{owner}/{session_name}"),
            text,
            error,
        }))
    }

    async fn reset_session(&self, session: &SessionKey) -> StoreResult<ResetSession> {
        let mut tx = self.begin_write().await?;

        let exists: Option<i64> =
            sqlx::query_scalar("SELECT 1 FROM sessions WHERE plugin = ?1 AND name = ?2 LIMIT 1")
                .bind(&session.plugin)
                .bind(&session.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;

        if exists.is_none() {
            return Ok(ResetSession::NotFound);
        }

        let has_active: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM runs \
             WHERE plugin = ?1 AND session_name = ?2 \
               AND status NOT IN ('completed', 'failed', 'cancelled') \
             LIMIT 1",
        )
        .bind(&session.plugin)
        .bind(&session.name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        if has_active.is_some() {
            return Ok(ResetSession::Busy);
        }

        let newest_run = sqlx::query(
            "SELECT seq, agent FROM runs \
             WHERE plugin = ?1 AND session_name = ?2 \
             ORDER BY seq DESC \
             LIMIT 1",
        )
        .bind(&session.plugin)
        .bind(&session.name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let emitted_cursor = if let Some(row) = newest_run {
            let max_seq: i64 = row.try_get("seq").map_err(db_err)?;
            let agent: String = row.try_get("agent").map_err(db_err)?;

            sqlx::query(
                "UPDATE sessions \
                 SET reset_after_seq = ?1, \
                     replacement_through_message_id = NULL, \
                     replacement_through_run_seq = NULL, \
                     replacement_through_turn_number = NULL, \
                     replacement_text = NULL \
                 WHERE plugin = ?2 AND name = ?3",
            )
            .bind(max_seq)
            .bind(&session.plugin)
            .bind(&session.name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            let cursor = append_event(
                &mut tx,
                EventType::SessionReset,
                &agent,
                &session.plugin,
                &session.name,
                None,
                &json!({}),
            )
            .await?;
            Some(cursor)
        } else {
            None
        };

        fault::point("reset_session.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("reset_session.after_commit");
        if let Some(cursor) = emitted_cursor {
            self.publish_cursor(cursor);
        }
        Ok(ResetSession::Done)
    }

    async fn begin_run(&self, run_id: &RunId) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query("SELECT status, agent, plugin, session_name FROM runs WHERE id = ?1")
            .bind(run_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let status_str: String = row.try_get("status").map_err(db_err)?;
        let status = parse_run_status(&status_str)?;
        let event_kind = match status {
            RunStatus::Queued => EventType::RunStarted,
            RunStatus::Resuming => EventType::RunResumed,
            _ => return Err(StoreError::StaleState(run_id.clone())),
        };

        let agent: String = row.try_get("agent").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;

        sqlx::query("UPDATE runs SET status = 'running' WHERE id = ?1")
            .bind(run_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        let cursor = append_event(
            &mut tx,
            event_kind,
            &agent,
            &plugin,
            &session_name,
            Some(run_id),
            &json!({}),
        )
        .await?;

        tx.commit().await.map_err(db_err)?;
        self.publish_cursor(cursor);
        Ok(())
    }

    async fn load_run(&self, run_id: &RunId) -> StoreResult<RunState> {
        let mut tx = self.readers.begin().await.map_err(db_err)?;

        let row = sqlx::query(
            "SELECT seq, id, plugin, agent, session_name, input_json, context_json, \
                    status, injections_json, before_done \
             FROM runs \
             WHERE id = ?1",
        )
        .bind(run_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let seq: i64 = row.try_get("seq").map_err(db_err)?;
        let id: String = row.try_get("id").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let agent: String = row.try_get("agent").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;
        let input_json: String = row.try_get("input_json").map_err(db_err)?;
        let context_json: String = row.try_get("context_json").map_err(db_err)?;
        let status_str: String = row.try_get("status").map_err(db_err)?;
        let injections_json: Option<String> = row.try_get("injections_json").map_err(db_err)?;
        let before_done_int: i64 = row.try_get("before_done").map_err(db_err)?;

        let run = Run {
            id: RunId(id),
            seq,
            agent,
            session: SessionKey {
                plugin,
                name: session_name,
            },
            input: from_json::<Vec<InputPart>>(&input_json)?,
            context: from_json::<Context>(&context_json)?,
            status: parse_run_status(&status_str)?,
        };
        let injections: Option<Injections> =
            injections_json.as_deref().map(from_json).transpose()?;
        let turns = load_turns_for_run(&mut tx, run_id.as_str()).await?;
        let steered = load_steered_for_run(&mut tx, run_id.as_str()).await?;

        Ok(RunState {
            run,
            injections,
            before_done: before_done_int != 0,
            turns,
            steered,
        })
    }

    async fn history(&self, run: &Run, limit: u32) -> StoreResult<Vec<PastRun>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut tx = self.readers.begin().await.map_err(db_err)?;

        let reset_after_seq: i64 = sqlx::query_scalar(
            "SELECT reset_after_seq FROM sessions WHERE plugin = ?1 AND name = ?2",
        )
        .bind(&run.session.plugin)
        .bind(&run.session.name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        .unwrap_or(0);

        let mut rows = sqlx::query(
            "SELECT id, seq, input_json \
             FROM runs \
             WHERE plugin = ?1 AND session_name = ?2 \
               AND seq < ?3 AND seq > ?4 \
               AND status IN ('completed', 'failed', 'cancelled') \
             ORDER BY seq DESC \
             LIMIT ?5",
        )
        .bind(&run.session.plugin)
        .bind(&run.session.name)
        .bind(run.seq)
        .bind(reset_after_seq)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;

        rows.reverse();

        let mut past_runs = Vec::with_capacity(rows.len());
        for row in rows {
            let id: String = row.try_get("id").map_err(db_err)?;
            let seq: i64 = row.try_get("seq").map_err(db_err)?;
            let input_json: String = row.try_get("input_json").map_err(db_err)?;
            let input: Vec<InputPart> = from_json(&input_json)?;
            let turns = load_turns_for_run(&mut tx, &id).await?;
            let steered = load_steered_for_run(&mut tx, &id).await?;
            past_runs.push(PastRun {
                id: RunId(id),
                seq,
                input,
                turns,
                steered,
            });
        }

        Ok(past_runs)
    }

    async fn upload_blob(
        &self,
        plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
        now: Timestamp,
    ) -> StoreResult<UploadBlob> {
        let mut tx = self.begin_write().await?;

        let cutoff = format_timestamp(now - chrono::Duration::seconds(BLOB_TTL_SECS));
        sqlx::query("DELETE FROM blobs WHERE used = 0 AND created_at <= ?1")
            .bind(&cutoff)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        let unused_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(size), 0) FROM blobs \
             WHERE plugin = ?1 AND used = 0 AND created_at > ?2",
        )
        .bind(plugin)
        .bind(&cutoff)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;

        let current_unused = usize::try_from(unused_bytes).unwrap_or(usize::MAX);
        if current_unused.saturating_add(data.len()) > MAX_UNUSED_BLOB_BYTES_PER_PLUGIN {
            return Ok(UploadBlob::Overloaded);
        }

        let blob_id = BlobId::generate();
        let size = data.len();
        let size_i64 = i64::try_from(size).map_err(db_err)?;
        let created_at = format_timestamp(now);

        sqlx::query(
            "INSERT INTO blobs (id, plugin, mime_type, size, data, created_at, used) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)",
        )
        .bind(blob_id.as_str())
        .bind(plugin)
        .bind(mime_type)
        .bind(size_i64)
        .bind(data)
        .bind(created_at)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        fault::point("upload_blob.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("upload_blob.after_commit");

        Ok(UploadBlob::Created(BlobMeta {
            blob_id,
            mime_type: mime_type.to_owned(),
            size,
        }))
    }

    async fn blob_metadata(&self, blob_ids: &[BlobId]) -> StoreResult<HashMap<BlobId, BlobMeta>> {
        if blob_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("SELECT id, mime_type, size FROM blobs WHERE id IN (");
        let mut sep = qb.separated(", ");
        for id in blob_ids {
            sep.push_bind(id.as_str());
        }
        qb.push(")");

        let rows = qb.build().fetch_all(&self.readers).await.map_err(db_err)?;
        let mut map = HashMap::with_capacity(rows.len());
        for row in rows {
            let id: String = row.try_get("id").map_err(db_err)?;
            let mime_type: String = row.try_get("mime_type").map_err(db_err)?;
            let size_i64: i64 = row.try_get("size").map_err(db_err)?;
            let size = usize::try_from(size_i64)
                .map_err(|_| corrupt_err(format!("invalid blob size: {size_i64}")))?;
            let blob_id = BlobId(id);
            map.insert(
                blob_id.clone(),
                BlobMeta {
                    blob_id,
                    mime_type,
                    size,
                },
            );
        }
        Ok(map)
    }

    async fn load_blobs(&self, blob_ids: &[BlobId]) -> StoreResult<HashMap<BlobId, ToolImage>> {
        if blob_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("SELECT id, mime_type, data FROM blobs WHERE id IN (");
        let mut sep = qb.separated(", ");
        for id in blob_ids {
            sep.push_bind(id.as_str());
        }
        qb.push(")");

        let rows = qb.build().fetch_all(&self.readers).await.map_err(db_err)?;
        let mut map = HashMap::with_capacity(rows.len());
        for row in rows {
            let id: String = row.try_get("id").map_err(db_err)?;
            let mime_type: String = row.try_get("mime_type").map_err(db_err)?;
            let data: Vec<u8> = row.try_get("data").map_err(db_err)?;
            map.insert(BlobId(id), ToolImage { mime_type, data });
        }
        Ok(map)
    }

    async fn tool_image_metadata(
        &self,
        run_id: &RunId,
        min_turn: u32,
    ) -> StoreResult<Vec<ToolImageMeta>> {
        let rows = sqlx::query(
            "SELECT i.call_id, i.position, i.mime_type, LENGTH(i.data) AS byte_len \
             FROM tool_result_images i \
             JOIN tool_calls tc ON tc.id = i.call_id \
             WHERE tc.run_id = ?1 AND tc.turn_number >= ?2 \
             ORDER BY tc.turn_number ASC, tc.position ASC, i.position ASC",
        )
        .bind(run_id.as_str())
        .bind(i64::from(min_turn))
        .fetch_all(&self.readers)
        .await
        .map_err(db_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let call_id: String = row.try_get("call_id").map_err(db_err)?;
            let pos_i64: i64 = row.try_get("position").map_err(db_err)?;
            let position = usize::try_from(pos_i64)
                .map_err(|_| corrupt_err(format!("invalid image position: {pos_i64}")))?;
            let mime_type: String = row.try_get("mime_type").map_err(db_err)?;
            let len_i64: i64 = row.try_get("byte_len").map_err(db_err)?;
            let size = usize::try_from(len_i64)
                .map_err(|_| corrupt_err(format!("invalid image byte length: {len_i64}")))?;
            out.push(ToolImageMeta {
                call_id: CallId(call_id),
                position,
                mime_type,
                size,
            });
        }
        Ok(out)
    }

    async fn load_selected_tool_images(
        &self,
        keys: &[(CallId, usize)],
    ) -> StoreResult<BTreeMap<CallId, Vec<ToolImage>>> {
        if keys.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut tx = self.readers.begin().await.map_err(db_err)?;
        let mut by_call: BTreeMap<CallId, Vec<ToolImage>> = BTreeMap::new();
        for (call_id, position) in keys {
            let row = sqlx::query(
                "SELECT mime_type, data FROM tool_result_images \
                 WHERE call_id = ?1 AND position = ?2",
            )
            .bind(call_id.as_str())
            .bind(i64::try_from(*position).map_err(db_err)?)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if let Some(row) = row {
                let mime_type: String = row.try_get("mime_type").map_err(db_err)?;
                let data: Vec<u8> = row.try_get("data").map_err(db_err)?;
                by_call
                    .entry(call_id.clone())
                    .or_default()
                    .push(ToolImage { mime_type, data });
            }
        }
        Ok(by_call)
    }

    async fn freeze_injections(&self, run_id: &RunId, injections: &Injections) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query("SELECT status, injections_json FROM runs WHERE id = ?1")
            .bind(run_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let status_str: String = row.try_get("status").map_err(db_err)?;
        if parse_run_status(&status_str)? != RunStatus::Running {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        let existing: Option<String> = row.try_get("injections_json").map_err(db_err)?;
        if existing.is_none() {
            let injections_json = to_json(injections)?;
            sqlx::query("UPDATE runs SET injections_json = ?1 WHERE id = ?2")
                .bind(injections_json)
                .bind(run_id.as_str())
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }

        fault::point("freeze_injections.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("freeze_injections.after_commit");
        Ok(())
    }

    async fn finish_before(&self, run_id: &RunId) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let status_str: Option<String> =
            sqlx::query_scalar("SELECT status FROM runs WHERE id = ?1")
                .bind(run_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;

        let Some(status_str) = status_str else {
            return Err(StoreError::NotFound);
        };
        if parse_run_status(&status_str)? != RunStatus::Running {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        sqlx::query("UPDATE runs SET before_done = 1 WHERE id = ?1")
            .bind(run_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        fault::point("finish_before.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("finish_before.after_commit");
        Ok(())
    }

    async fn record_reply(
        &self,
        run_id: &RunId,
        turn: u32,
        message_id: &MessageId,
        reply: &ChatReply,
    ) -> StoreResult<Turn> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query("SELECT status, agent, plugin, session_name FROM runs WHERE id = ?1")
            .bind(run_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let status_str: String = row.try_get("status").map_err(db_err)?;
        if parse_run_status(&status_str)? != RunStatus::Running {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        let agent: String = row.try_get("agent").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;

        let usage_json = reply.usage.as_ref().map(to_json).transpose()?;
        sqlx::query(
            "INSERT INTO turns (run_id, turn_number, message_id, text, reasoning, usage_json) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .bind(run_id.as_str())
        .bind(i64::from(turn))
        .bind(message_id.as_str())
        .bind(reply.text.as_deref())
        .bind(reply.reasoning.as_deref())
        .bind(usage_json.as_deref())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let mut calls = Vec::with_capacity(reply.calls.len());
        for (pos, model_call) in reply.calls.iter().enumerate() {
            let call_id = CallId::generate();
            sqlx::query(
                "INSERT INTO tool_calls \
                 (id, run_id, turn_number, position, wire_name, raw_arguments, status) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending')",
            )
            .bind(call_id.as_str())
            .bind(run_id.as_str())
            .bind(i64::from(turn))
            .bind(i64::try_from(pos).map_err(db_err)?)
            .bind(&model_call.name)
            .bind(&model_call.arguments)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            calls.push(ToolCall {
                id: call_id,
                wire_name: model_call.name.clone(),
                raw_arguments: model_call.arguments.clone(),
                status: ToolCallStatus::Pending,
                frozen_arguments: None,
                frozen_bound: None,
                replay_safe: false,
                result: None,
            });
        }

        let mut emitted_cursor = append_event(
            &mut tx,
            EventType::ModelCompleted,
            &agent,
            &plugin,
            &session_name,
            Some(run_id),
            &json!({
                "message_id": message_id,
                "turn": turn,
                "usage": reply.usage,
            }),
        )
        .await?;

        if let Some(text) = reply.text.as_deref().filter(|t| !t.is_empty()) {
            emitted_cursor = append_event(
                &mut tx,
                EventType::MessageCompleted,
                &agent,
                &plugin,
                &session_name,
                Some(run_id),
                &json!({
                    "message_id": message_id,
                    "turn": turn,
                    "text": text,
                }),
            )
            .await?;
        }

        fault::point("record_reply.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("record_reply.after_commit");
        self.publish_cursor(emitted_cursor);

        Ok(Turn {
            number: turn,
            message_id: message_id.clone(),
            text: reply.text.clone(),
            reasoning: reply.reasoning.clone(),
            calls,
            usage: reply.usage,
        })
    }

    async fn freeze_arguments(
        &self,
        call_id: &CallId,
        arguments: &JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<JsonObject> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query(
            "SELECT tc.run_id, r.status AS run_status, tc.status AS call_status, \
                    tc.frozen_arguments_json \
             FROM tool_calls tc \
             JOIN runs r ON r.id = tc.run_id \
             WHERE tc.id = ?1",
        )
        .bind(call_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let run_id = RunId(row.try_get::<String, _>("run_id").map_err(db_err)?);
        let run_status =
            parse_run_status(&row.try_get::<String, _>("run_status").map_err(db_err)?)?;
        let call_status =
            parse_tool_call_status(&row.try_get::<String, _>("call_status").map_err(db_err)?)?;

        if run_status != RunStatus::Running || call_status != ToolCallStatus::Pending {
            return Err(StoreError::StaleState(run_id));
        }

        let existing_json: Option<String> = row.try_get("frozen_arguments_json").map_err(db_err)?;

        let result = if let Some(existing) = existing_json {
            from_json::<JsonObject>(&existing)?
        } else {
            let args_json = to_json(arguments)?;
            sqlx::query(
                "UPDATE tool_calls SET frozen_arguments_json = ?1, frozen_bound_json = ?2 \
                 WHERE id = ?3",
            )
            .bind(args_json)
            .bind(to_json(bound)?)
            .bind(call_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            arguments.clone()
        };

        fault::point("freeze_arguments.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("freeze_arguments.after_commit");
        Ok(result)
    }

    async fn start_tool(
        &self,
        call_id: &CallId,
        tool: &QualifiedTool,
        replay: Replay,
    ) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query(
            "SELECT tc.run_id, r.status AS run_status, r.agent, r.plugin, r.session_name, \
                    tc.turn_number, tc.status AS call_status, tc.frozen_arguments_json \
             FROM tool_calls tc \
             JOIN runs r ON r.id = tc.run_id \
             WHERE tc.id = ?1",
        )
        .bind(call_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let run_id = RunId(row.try_get::<String, _>("run_id").map_err(db_err)?);
        let run_status =
            parse_run_status(&row.try_get::<String, _>("run_status").map_err(db_err)?)?;
        let call_status =
            parse_tool_call_status(&row.try_get::<String, _>("call_status").map_err(db_err)?)?;
        let frozen_json: Option<String> = row.try_get("frozen_arguments_json").map_err(db_err)?;

        let Some(frozen_json) = frozen_json else {
            return Err(StoreError::StaleState(run_id));
        };
        if run_status != RunStatus::Running || call_status != ToolCallStatus::Pending {
            return Err(StoreError::StaleState(run_id));
        }

        let frozen_args: JsonObject = from_json(&frozen_json)?;
        let agent: String = row.try_get("agent").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;
        let turn_num_i64: i64 = row.try_get("turn_number").map_err(db_err)?;
        let turn = u32::try_from(turn_num_i64)
            .map_err(|_| corrupt_err(format!("invalid turn_number: {turn_num_i64}")))?;

        sqlx::query("UPDATE tool_calls SET status = 'started', replay_safe = ?1 WHERE id = ?2")
            .bind(replay == Replay::Safe)
            .bind(call_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        let cursor = append_event(
            &mut tx,
            EventType::ToolStarted,
            &agent,
            &plugin,
            &session_name,
            Some(&run_id),
            &json!({
                "call_id": call_id,
                "turn": turn,
                "tool": tool.to_string(),
                "arguments": frozen_args,
            }),
        )
        .await?;

        fault::point("start_tool.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("start_tool.after_commit");
        self.publish_cursor(cursor);
        Ok(())
    }

    async fn finish_tool(
        &self,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
    ) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query(
            "SELECT tc.run_id, r.status AS run_status, r.agent, r.plugin, r.session_name, \
                    tc.turn_number, tc.status AS call_status \
             FROM tool_calls tc \
             JOIN runs r ON r.id = tc.run_id \
             WHERE tc.id = ?1",
        )
        .bind(call_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let run_id = RunId(row.try_get::<String, _>("run_id").map_err(db_err)?);
        let run_status =
            parse_run_status(&row.try_get::<String, _>("run_status").map_err(db_err)?)?;
        let call_status =
            parse_tool_call_status(&row.try_get::<String, _>("call_status").map_err(db_err)?)?;

        if !matches!(run_status, RunStatus::Running | RunStatus::Cancelling)
            || call_status == ToolCallStatus::Done
        {
            return Err(StoreError::StaleState(run_id));
        }

        let agent: String = row.try_get("agent").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;
        let turn_num_i64: i64 = row.try_get("turn_number").map_err(db_err)?;
        let turn = u32::try_from(turn_num_i64)
            .map_err(|_| corrupt_err(format!("invalid turn_number: {turn_num_i64}")))?;

        sqlx::query(
            "UPDATE tool_calls \
             SET status = 'done', result_outcome = ?1, result_text = ?2 \
             WHERE id = ?3",
        )
        .bind(tool_outcome_str(result.outcome))
        .bind(&result.text)
        .bind(call_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        for (position, image) in result.images.iter().enumerate() {
            let pos_i64 = i64::try_from(position)
                .map_err(|_| corrupt_err(format!("image position overflow: {position}")))?;
            sqlx::query(
                "INSERT INTO tool_result_images (call_id, position, mime_type, data) \
                 VALUES (?1, ?2, ?3, ?4)",
            )
            .bind(call_id.as_str())
            .bind(pos_i64)
            .bind(&image.mime_type)
            .bind(&image.data)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        let cursor = append_event(
            &mut tx,
            EventType::ToolCompleted,
            &agent,
            &plugin,
            &session_name,
            Some(&run_id),
            &json!({
                "call_id": call_id,
                "turn": turn,
                "tool": tool,
                "outcome": result.outcome,
                "text": result.text,
            }),
        )
        .await?;

        fault::point("finish_tool.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("finish_tool.after_commit");
        self.publish_cursor(cursor);
        Ok(())
    }

    async fn complete_run(&self, run_id: &RunId) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query("SELECT status, agent, plugin, session_name FROM runs WHERE id = ?1")
            .bind(run_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let status = parse_run_status(&row.try_get::<String, _>("status").map_err(db_err)?)?;
        if status != RunStatus::Running {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        let has_unfinished: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM tool_calls WHERE run_id = ?1 AND status != 'done' LIMIT 1",
        )
        .bind(run_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if has_unfinished.is_some() {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        let has_pending_steered: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM steered_messages \
             WHERE run_id = ?1 \
               AND (delivered_turn IS NULL \
                    OR delivered_turn > COALESCE((SELECT MAX(turn_number) FROM turns WHERE run_id = ?1), 0)) \
             LIMIT 1",
        )
        .bind(run_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if has_pending_steered.is_some() {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        let final_text: Option<String> = sqlx::query_scalar(
            "SELECT text FROM turns WHERE run_id = ?1 ORDER BY turn_number DESC LIMIT 1",
        )
        .bind(run_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        .flatten();

        let agent: String = row.try_get("agent").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;

        sqlx::query("UPDATE runs SET status = 'completed', final_text = ?1 WHERE id = ?2")
            .bind(final_text.as_deref())
            .bind(run_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        let cursor = append_event(
            &mut tx,
            EventType::RunCompleted,
            &agent,
            &plugin,
            &session_name,
            Some(run_id),
            &json!({ "text": final_text }),
        )
        .await?;

        fault::point("complete_run.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("complete_run.after_commit");
        self.publish_cursor(cursor);
        Ok(())
    }

    async fn fail_run(&self, run_id: &RunId, error: &RunError) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query("SELECT status, agent, plugin, session_name FROM runs WHERE id = ?1")
            .bind(run_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let status = parse_run_status(&row.try_get::<String, _>("status").map_err(db_err)?)?;
        if status != RunStatus::Running {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        let agent: String = row.try_get("agent").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;

        close_open_hooks(&mut tx, run_id, "run failed").await?;
        finalize_unfinished_calls(&mut tx, &agent, &plugin, &session_name, run_id).await?;

        let error_json = to_json(error)?;
        sqlx::query("UPDATE runs SET status = 'failed', error_json = ?1 WHERE id = ?2")
            .bind(error_json)
            .bind(run_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        let cursor = append_event(
            &mut tx,
            EventType::RunFailed,
            &agent,
            &plugin,
            &session_name,
            Some(run_id),
            &json!({
                "code": error.code,
                "message": error.message,
            }),
        )
        .await?;

        tx.commit().await.map_err(db_err)?;
        self.publish_cursor(cursor);
        Ok(())
    }

    async fn finish_cancel(&self, run_id: &RunId) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query("SELECT status, agent, plugin, session_name FROM runs WHERE id = ?1")
            .bind(run_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let status = parse_run_status(&row.try_get::<String, _>("status").map_err(db_err)?)?;
        if status != RunStatus::Cancelling {
            return Err(StoreError::StaleState(run_id.clone()));
        }

        let agent: String = row.try_get("agent").map_err(db_err)?;
        let plugin: String = row.try_get("plugin").map_err(db_err)?;
        let session_name: String = row.try_get("session_name").map_err(db_err)?;

        close_open_hooks(&mut tx, run_id, "run cancelled").await?;
        finalize_unfinished_calls(&mut tx, &agent, &plugin, &session_name, run_id).await?;

        sqlx::query("UPDATE runs SET status = 'cancelled' WHERE id = ?1")
            .bind(run_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        let cursor = append_event(
            &mut tx,
            EventType::RunCancelled,
            &agent,
            &plugin,
            &session_name,
            Some(run_id),
            &json!({}),
        )
        .await?;

        tx.commit().await.map_err(db_err)?;
        self.publish_cursor(cursor);
        Ok(())
    }

    async fn open_hook(&self, slot: &HookSlot) -> StoreResult<HookRecord> {
        let mut tx = self.begin_write().await?;

        let status_str: Option<String> =
            sqlx::query_scalar("SELECT status FROM runs WHERE id = ?1")
                .bind(slot.run_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;

        let Some(status_str) = status_str else {
            return Err(StoreError::NotFound);
        };
        if parse_run_status(&status_str)? != RunStatus::Running {
            return Err(StoreError::StaleState(slot.run_id.clone()));
        }

        if let Some(call_id) = &slot.call_id {
            let call_run: Option<String> =
                sqlx::query_scalar("SELECT run_id FROM tool_calls WHERE id = ?1")
                    .bind(call_id.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if call_run.as_deref() != Some(slot.run_id.as_str()) {
                return Err(StoreError::NotFound);
            }
        }

        let call_key = slot.call_id.as_ref().map_or("", CallId::as_str);
        let turn_key = slot.turn_number.map_or(0i64, i64::from);
        let reason_key = slot.reason.map_or("", |r| r.as_str());
        let point_str = hook_point_str(slot.point);
        let mode_str = hook_mode_str(slot.mode);

        let existing = sqlx::query(
            "SELECT id, state, expires_at, decision_json \
             FROM hooks \
             WHERE run_id = ?1 AND COALESCE(call_id, '') = ?2 \
               AND COALESCE(turn_number, 0) = ?3 AND COALESCE(reason, '') = ?4 \
               AND plugin = ?5 AND point = ?6 AND mode = ?7",
        )
        .bind(slot.run_id.as_str())
        .bind(call_key)
        .bind(turn_key)
        .bind(reason_key)
        .bind(&slot.plugin)
        .bind(point_str)
        .bind(mode_str)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        if let Some(row) = existing {
            let id: String = row.try_get("id").map_err(db_err)?;
            let state_str: String = row.try_get("state").map_err(db_err)?;
            let expires_at: Option<String> = row.try_get("expires_at").map_err(db_err)?;
            let decision_json: Option<String> = row.try_get("decision_json").map_err(db_err)?;
            let state = match state_str.as_str() {
                "calling" => HookState::Calling,
                "suspended" => {
                    let ts = expires_at.as_deref().ok_or_else(|| {
                        corrupt_err(format!("suspended hook {id} lacks expires_at"))
                    })?;
                    HookState::Suspended {
                        expires_at: parse_timestamp(ts)?,
                    }
                }
                "resolved" => {
                    let json = decision_json
                        .as_deref()
                        .ok_or_else(|| corrupt_err(format!("resolved hook {id} lacks decision")))?;
                    HookState::Resolved(from_json(json)?)
                }
                other => return Err(corrupt_err(format!("unknown hook state: {other}"))),
            };

            return Ok(HookRecord {
                id: HookId(id),
                slot: slot.clone(),
                state,
            });
        }

        let hook_id = HookId::generate();
        sqlx::query(
            "INSERT INTO hooks (id, run_id, call_id, turn_number, reason, plugin, point, mode, state) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'calling')",
        )
        .bind(hook_id.as_str())
        .bind(slot.run_id.as_str())
        .bind(slot.call_id.as_ref().map(CallId::as_str))
        .bind(slot.turn_number.map(i64::from))
        .bind(slot.reason.map(|r| r.as_str()))
        .bind(&slot.plugin)
        .bind(point_str)
        .bind(mode_str)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        fault::point("open_hook.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("open_hook.after_commit");

        Ok(HookRecord {
            id: hook_id,
            slot: slot.clone(),
            state: HookState::Calling,
        })
    }

    async fn suspend_hook(
        &self,
        hook_id: &HookId,
        expires_at: Timestamp,
    ) -> StoreResult<SuspendHook> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query(
            "SELECT h.run_id, h.state AS hook_state, h.decision_json, \
                    r.status AS run_status, r.agent, r.plugin, r.session_name \
             FROM hooks h \
             JOIN runs r ON r.id = h.run_id \
             WHERE h.id = ?1",
        )
        .bind(hook_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let run_id = RunId(row.try_get::<String, _>("run_id").map_err(db_err)?);
        let run_status =
            parse_run_status(&row.try_get::<String, _>("run_status").map_err(db_err)?)?;
        if run_status != RunStatus::Running {
            return Err(StoreError::StaleState(run_id));
        }

        let hook_state: String = row.try_get("hook_state").map_err(db_err)?;
        match hook_state.as_str() {
            "resolved" => {
                let decision_json: String = row.try_get("decision_json").map_err(db_err)?;
                let decision: HookDecision = from_json(&decision_json)?;
                Ok(SuspendHook::AlreadyResolved(decision))
            }
            "calling" => {
                let agent: String = row.try_get("agent").map_err(db_err)?;
                let plugin: String = row.try_get("plugin").map_err(db_err)?;
                let session_name: String = row.try_get("session_name").map_err(db_err)?;

                sqlx::query("UPDATE hooks SET state = 'suspended', expires_at = ?1 WHERE id = ?2")
                    .bind(format_timestamp(expires_at))
                    .bind(hook_id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;

                sqlx::query("UPDATE runs SET status = 'suspended' WHERE id = ?1")
                    .bind(run_id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;

                let cursor = append_event(
                    &mut tx,
                    EventType::RunSuspended,
                    &agent,
                    &plugin,
                    &session_name,
                    Some(&run_id),
                    &json!({
                        "hook_id": hook_id,
                        "expires_at": expires_at,
                    }),
                )
                .await?;

                fault::point("suspend_hook.before_commit");
                tx.commit().await.map_err(db_err)?;
                fault::point("suspend_hook.after_commit");
                self.publish_cursor(cursor);
                Ok(SuspendHook::Suspended)
            }
            _ => Err(StoreError::StaleState(run_id)),
        }
    }

    async fn settle_hook(
        &self,
        hook_id: &HookId,
        decision: &HookDecision,
    ) -> StoreResult<HookDecision> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query(
            "SELECT h.run_id, h.state AS hook_state, h.decision_json, r.status AS run_status \
             FROM hooks h \
             JOIN runs r ON r.id = h.run_id \
             WHERE h.id = ?1",
        )
        .bind(hook_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let run_id = RunId(row.try_get::<String, _>("run_id").map_err(db_err)?);
        let hook_state: String = row.try_get("hook_state").map_err(db_err)?;

        if hook_state == "resolved" {
            let decision_json: String = row.try_get("decision_json").map_err(db_err)?;
            return from_json(&decision_json);
        }

        let run_status =
            parse_run_status(&row.try_get::<String, _>("run_status").map_err(db_err)?)?;
        if hook_state != "calling"
            || !matches!(run_status, RunStatus::Running | RunStatus::Cancelling)
        {
            return Err(StoreError::StaleState(run_id));
        }

        let decision_json = to_json(decision)?;
        sqlx::query(
            "UPDATE hooks SET state = 'resolved', decision_json = ?1, expires_at = NULL \
             WHERE id = ?2",
        )
        .bind(decision_json)
        .bind(hook_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        Ok(decision.clone())
    }

    async fn session_replacement(
        &self,
        session: &SessionKey,
    ) -> StoreResult<Option<SessionReplacement>> {
        let row = sqlx::query(
            "SELECT replacement_through_message_id, replacement_through_run_seq, \
                    replacement_through_turn_number, replacement_text \
             FROM sessions \
             WHERE plugin = ?1 AND name = ?2",
        )
        .bind(&session.plugin)
        .bind(&session.name)
        .fetch_optional(&self.readers)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Ok(None);
        };
        let message_id: Option<String> = row
            .try_get("replacement_through_message_id")
            .map_err(db_err)?;
        let Some(message_id) = message_id else {
            return Ok(None);
        };
        let run_seq: Option<i64> = row.try_get("replacement_through_run_seq").map_err(db_err)?;
        let turn_num: Option<i64> = row
            .try_get("replacement_through_turn_number")
            .map_err(db_err)?;
        let text: Option<String> = row.try_get("replacement_text").map_err(db_err)?;

        let (Some(through_run_seq), Some(turn_i64), Some(text)) = (run_seq, turn_num, text) else {
            return Err(corrupt_err(format!(
                "incomplete replacement columns on session {session}"
            )));
        };
        let through_turn_number = u32::try_from(turn_i64)
            .map_err(|_| corrupt_err(format!("invalid replacement turn_number: {turn_i64}")))?;

        Ok(Some(SessionReplacement {
            through_message_id: MessageId(message_id),
            through_run_seq,
            through_turn_number,
            text,
        }))
    }

    async fn latest_session_usage(&self, run: &Run) -> StoreResult<Option<Usage>> {
        let mut tx = self.readers.begin().await.map_err(db_err)?;

        let reset_after_seq: i64 = sqlx::query_scalar(
            "SELECT reset_after_seq FROM sessions WHERE plugin = ?1 AND name = ?2",
        )
        .bind(&run.session.plugin)
        .bind(&run.session.name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?
        .unwrap_or(0);

        let usage_json: Option<Option<String>> = sqlx::query_scalar(
            "SELECT t.usage_json \
             FROM turns t \
             JOIN runs r ON r.id = t.run_id \
             WHERE r.plugin = ?1 AND r.session_name = ?2 \
               AND r.seq < ?3 AND r.seq > ?4 \
               AND r.status IN ('completed', 'failed', 'cancelled') \
             ORDER BY r.seq DESC, t.turn_number DESC \
             LIMIT 1",
        )
        .bind(&run.session.plugin)
        .bind(&run.session.name)
        .bind(run.seq)
        .bind(reset_after_seq)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(Some(json)) = usage_json else {
            return Ok(None);
        };
        from_json(&json).map(Some)
    }

    async fn finish_model_before(
        &self,
        hook_id: &HookId,
        replacement: Option<&SessionReplacement>,
    ) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query(
            "SELECT h.run_id, h.state AS hook_state, \
                    r.status AS run_status, r.plugin, r.session_name \
             FROM hooks h \
             JOIN runs r ON r.id = h.run_id \
             WHERE h.id = ?1",
        )
        .bind(hook_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Err(StoreError::NotFound);
        };

        let run_id = RunId(row.try_get::<String, _>("run_id").map_err(db_err)?);
        let run_status =
            parse_run_status(&row.try_get::<String, _>("run_status").map_err(db_err)?)?;
        if run_status != RunStatus::Running {
            return Err(StoreError::StaleState(run_id));
        }

        let hook_state: String = row.try_get("hook_state").map_err(db_err)?;
        if hook_state == "resolved" {
            return Ok(());
        }
        if hook_state != "calling" {
            return Err(StoreError::StaleState(run_id));
        }

        if let Some(rep) = replacement {
            let plugin: String = row.try_get("plugin").map_err(db_err)?;
            let session_name: String = row.try_get("session_name").map_err(db_err)?;
            sqlx::query(
                "UPDATE sessions \
                 SET replacement_through_message_id = ?1, \
                     replacement_through_run_seq = ?2, \
                     replacement_through_turn_number = ?3, \
                     replacement_text = ?4 \
                 WHERE plugin = ?5 AND name = ?6",
            )
            .bind(rep.through_message_id.as_str())
            .bind(rep.through_run_seq)
            .bind(i64::from(rep.through_turn_number))
            .bind(&rep.text)
            .bind(&plugin)
            .bind(&session_name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        let decision_json = to_json(&HookDecision::Continue)?;
        sqlx::query(
            "UPDATE hooks SET state = 'resolved', decision_json = ?1, expires_at = NULL \
             WHERE id = ?2",
        )
        .bind(decision_json)
        .bind(hook_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        fault::point("finish_model_before.before_commit");
        tx.commit().await.map_err(db_err)?;
        fault::point("finish_model_before.after_commit");
        Ok(())
    }

    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: &HookDecision,
        by: Option<&str>,
        now: Timestamp,
    ) -> StoreResult<ResolveHook> {
        let mut tx = self.begin_write().await?;

        let row = sqlx::query(
            "SELECT h.run_id, h.plugin AS hook_plugin, h.mode, h.state AS hook_state, \
                    h.expires_at, r.status AS run_status \
             FROM hooks h \
             JOIN runs r ON r.id = h.run_id \
             WHERE h.id = ?1",
        )
        .bind(hook_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(row) = row else {
            return Ok(ResolveHook::NotFound);
        };

        let hook_plugin: String = row.try_get("hook_plugin").map_err(db_err)?;
        // Only gates wait for a decision. Marking a mutate hook answered here
        // would drop the change its reply still carries.
        let mode: String = row.try_get("mode").map_err(db_err)?;
        if hook_plugin != plugin || mode != hook_mode_str(HookMode::Gate) {
            return Ok(ResolveHook::NotFound);
        }

        let run_id = RunId(row.try_get::<String, _>("run_id").map_err(db_err)?);
        let run_status =
            parse_run_status(&row.try_get::<String, _>("run_status").map_err(db_err)?)?;
        let hook_state: String = row.try_get("hook_state").map_err(db_err)?;

        match hook_state.as_str() {
            "resolved" => Ok(ResolveHook::AlreadyResolved),
            "suspended" => {
                let expires_str: String = row.try_get("expires_at").map_err(db_err)?;
                let expires_at = parse_timestamp(&expires_str)?;
                if now >= expires_at || run_status != RunStatus::Suspended {
                    return Ok(ResolveHook::AlreadyResolved);
                }

                let decision_json = to_json(decision)?;
                sqlx::query(
                    "UPDATE hooks \
                     SET state = 'resolved', decision_json = ?1, resolved_by = ?2, expires_at = NULL \
                     WHERE id = ?3",
                )
                .bind(decision_json)
                .bind(by)
                .bind(hook_id.as_str())
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;

                sqlx::query("UPDATE runs SET status = 'resuming' WHERE id = ?1")
                    .bind(run_id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;

                fault::point("resolve_hook.before_commit");
                tx.commit().await.map_err(db_err)?;
                fault::point("resolve_hook.after_commit");
                Ok(ResolveHook::Resuming(run_id))
            }
            "calling" => {
                if run_status.is_terminal() {
                    return Ok(ResolveHook::AlreadyResolved);
                }

                let decision_json = to_json(decision)?;
                sqlx::query(
                    "UPDATE hooks \
                     SET state = 'resolved', decision_json = ?1, resolved_by = ?2 \
                     WHERE id = ?3",
                )
                .bind(decision_json)
                .bind(by)
                .bind(hook_id.as_str())
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;

                fault::point("resolve_hook.before_commit");
                tx.commit().await.map_err(db_err)?;
                fault::point("resolve_hook.after_commit");
                Ok(ResolveHook::Recorded)
            }
            other => Err(corrupt_err(format!("unknown hook state: {other}"))),
        }
    }

    async fn expire_hooks(&self, now: Timestamp) -> StoreResult<Vec<RunId>> {
        let mut tx = self.begin_write().await?;
        let now_str = format_timestamp(now);

        let rows = sqlx::query(
            "SELECT h.id AS hook_id, h.run_id \
             FROM hooks h \
             JOIN runs r ON r.id = h.run_id \
             WHERE h.state = 'suspended' AND h.expires_at <= ?1 AND r.status = 'suspended' \
             ORDER BY r.seq ASC",
        )
        .bind(&now_str)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;

        if rows.is_empty() {
            return Ok(Vec::new());
        }

        let decision_json = to_json(&HookDecision::Block {
            reason: "hook expired".to_owned(),
        })?;

        let mut resuming = Vec::with_capacity(rows.len());
        for row in rows {
            let hook_id: String = row.try_get("hook_id").map_err(db_err)?;
            let run_id: String = row.try_get("run_id").map_err(db_err)?;

            sqlx::query(
                "UPDATE hooks \
                 SET state = 'resolved', decision_json = ?1, expires_at = NULL \
                 WHERE id = ?2",
            )
            .bind(&decision_json)
            .bind(&hook_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            let updated = sqlx::query(
                "UPDATE runs SET status = 'resuming' WHERE id = ?1 AND status = 'suspended'",
            )
            .bind(&run_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            if updated.rows_affected() > 0 {
                resuming.push(RunId(run_id));
            }
        }

        tx.commit().await.map_err(db_err)?;
        Ok(resuming)
    }

    async fn next_expiry(&self) -> StoreResult<Option<Timestamp>> {
        let min_ts: Option<String> = sqlx::query_scalar(
            "SELECT MIN(expires_at) FROM hooks WHERE state = 'suspended' AND expires_at IS NOT NULL",
        )
        .fetch_one(&self.readers)
        .await
        .map_err(db_err)?;

        min_ts.as_deref().map(parse_timestamp).transpose()
    }

    async fn unfinished_runs(&self) -> StoreResult<Vec<Run>> {
        let rows = sqlx::query(
            "SELECT seq, id, plugin, agent, session_name, input_json, context_json, status \
             FROM runs \
             WHERE status NOT IN ('completed', 'failed', 'cancelled') \
             ORDER BY seq ASC",
        )
        .fetch_all(&self.readers)
        .await
        .map_err(db_err)?;

        let mut runs = Vec::with_capacity(rows.len());
        for row in rows {
            let seq: i64 = row.try_get("seq").map_err(db_err)?;
            let id: String = row.try_get("id").map_err(db_err)?;
            let plugin: String = row.try_get("plugin").map_err(db_err)?;
            let agent: String = row.try_get("agent").map_err(db_err)?;
            let session_name: String = row.try_get("session_name").map_err(db_err)?;
            let input_json: String = row.try_get("input_json").map_err(db_err)?;
            let context_json: String = row.try_get("context_json").map_err(db_err)?;
            let status_str: String = row.try_get("status").map_err(db_err)?;

            runs.push(Run {
                id: RunId(id),
                seq,
                agent,
                session: SessionKey {
                    plugin,
                    name: session_name,
                },
                input: from_json(&input_json)?,
                context: from_json(&context_json)?,
                status: parse_run_status(&status_str)?,
            });
        }

        Ok(runs)
    }

    fn watch_cursor(&self) -> watch::Receiver<Cursor> {
        self.cursor_tx.subscribe()
    }

    async fn read_events(
        &self,
        plugin: &str,
        filter: &EventFilter,
        after: Cursor,
        limit: u32,
    ) -> StoreResult<EventBatch> {
        if limit == 0 {
            return Ok(EventBatch {
                events: Vec::new(),
                scanned_to: after,
            });
        }

        let mut tx = self.readers.begin().await.map_err(db_err)?;

        let max_cursor: Cursor = sqlx::query_scalar("SELECT COALESCE(MAX(cursor), 0) FROM events")
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;

        if max_cursor <= after {
            return Ok(EventBatch {
                events: Vec::new(),
                scanned_to: after,
            });
        }

        if (!filter.own && filter.observe.is_empty())
            || filter.agents.as_ref().is_some_and(Vec::is_empty)
            || filter.types.as_ref().is_some_and(Vec::is_empty)
        {
            return Ok(EventBatch {
                events: Vec::new(),
                scanned_to: max_cursor,
            });
        }

        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "SELECT e.cursor, e.kind, e.time, e.agent, e.session, e.run_id, \
                    e.origin_plugin, e.data_json, r.metadata_json \
             FROM events e \
             LEFT JOIN runs r ON r.id = e.run_id \
             WHERE e.cursor > ",
        );
        qb.push_bind(after);
        qb.push(" AND e.cursor <= ");
        qb.push_bind(max_cursor);

        // Visibility clause.
        qb.push(" AND (");
        if filter.own {
            qb.push("e.origin_plugin = ");
            qb.push_bind(plugin);
            if !filter.observe.is_empty() {
                qb.push(" OR ");
            }
        }
        if !filter.observe.is_empty() {
            qb.push("e.agent IN (");
            let mut sep = qb.separated(", ");
            for agent in &filter.observe {
                sep.push_bind(agent.as_str());
            }
            qb.push(")");
        }
        qb.push(")");

        // Optional agent filter.
        if let Some(agents) = &filter.agents {
            qb.push(" AND e.agent IN (");
            let mut sep = qb.separated(", ");
            for agent in agents {
                sep.push_bind(agent.as_str());
            }
            qb.push(")");
        }

        // Optional event type filter.
        if let Some(types) = &filter.types {
            qb.push(" AND e.kind IN (");
            let mut sep = qb.separated(", ");
            for kind in types {
                sep.push_bind(kind.as_str());
            }
            qb.push(")");
        }

        qb.push(" ORDER BY e.cursor ASC LIMIT ");
        qb.push_bind(i64::from(limit) + 1);

        let mut rows = qb.build().fetch_all(&mut *tx).await.map_err(db_err)?;

        let has_more = rows.len() > limit as usize;
        if has_more {
            rows.truncate(limit as usize);
        }

        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            let cursor: Cursor = row.try_get("cursor").map_err(db_err)?;
            let kind_str: String = row.try_get("kind").map_err(db_err)?;
            let time_str: String = row.try_get("time").map_err(db_err)?;
            let agent: String = row.try_get("agent").map_err(db_err)?;
            let session: String = row.try_get("session").map_err(db_err)?;
            let run_id: Option<String> = row.try_get("run_id").map_err(db_err)?;
            let origin_plugin: String = row.try_get("origin_plugin").map_err(db_err)?;
            let data_json: String = row.try_get("data_json").map_err(db_err)?;
            let metadata_json: Option<String> = row.try_get("metadata_json").map_err(db_err)?;

            let kind = parse_event_type(&kind_str)?;
            let mut data: Value = from_json(&data_json)?;
            let metadata = if origin_plugin == plugin {
                if kind == EventType::RunSteered {
                    let steer_meta: Option<Option<String>> = sqlx::query_scalar(
                        "SELECT metadata_json FROM steered_messages \
                         WHERE plugin = ?1 AND request_id = ?2",
                    )
                    .bind(&origin_plugin)
                    .bind(data["request_id"].as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    steer_meta.flatten().as_deref().map(from_json).transpose()?
                } else {
                    metadata_json.as_deref().map(from_json).transpose()?
                }
            } else {
                if kind == EventType::ToolStarted {
                    // Others see what the model asked for, not what a hook added.
                    let raw: String =
                        sqlx::query_scalar("SELECT raw_arguments FROM tool_calls WHERE id = ?1")
                            .bind(data["call_id"].as_str())
                            .fetch_one(&mut *tx)
                            .await
                            .map_err(db_err)?;
                    data["arguments"] = serde_json::from_str(&raw).unwrap_or(Value::Null);
                } else if kind == EventType::RunSteered {
                    data = json!({ "turn": data["turn"] });
                }
                None
            };

            events.push(Event {
                cursor,
                kind,
                time: parse_timestamp(&time_str)?,
                agent,
                session,
                run_id: run_id.map(RunId),
                metadata,
                data,
            });
        }

        let scanned_to = if has_more {
            events.last().map_or(after, |e| e.cursor)
        } else {
            max_cursor
        };

        Ok(EventBatch { events, scanned_to })
    }

    async fn open_subscription(
        &self,
        plugin: &str,
        name: &str,
        filter: &str,
        from: SubscribeFrom,
    ) -> StoreResult<OpenSubscription> {
        let mut tx = self.begin_write().await?;

        let existing = sqlx::query(
            "SELECT filter, acked_cursor FROM subscriptions WHERE plugin = ?1 AND name = ?2",
        )
        .bind(plugin)
        .bind(name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        if let Some(row) = existing {
            let existing_filter: String = row.try_get("filter").map_err(db_err)?;
            if existing_filter == filter {
                let acked: Cursor = row.try_get("acked_cursor").map_err(db_err)?;
                return Ok(OpenSubscription::Open { acked });
            }
            return Ok(OpenSubscription::Conflict);
        }

        let acked: Cursor = match from {
            SubscribeFrom::Earliest => 0,
            SubscribeFrom::Now => sqlx::query_scalar("SELECT COALESCE(MAX(cursor), 0) FROM events")
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?,
        };

        sqlx::query(
            "INSERT INTO subscriptions (plugin, name, filter, acked_cursor) \
             VALUES (?1, ?2, ?3, ?4)",
        )
        .bind(plugin)
        .bind(name)
        .bind(filter)
        .bind(acked)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        Ok(OpenSubscription::Open { acked })
    }

    async fn ack(&self, plugin: &str, name: &str, cursor: Cursor) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let current: Option<Cursor> = sqlx::query_scalar(
            "SELECT acked_cursor FROM subscriptions WHERE plugin = ?1 AND name = ?2",
        )
        .bind(plugin)
        .bind(name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let Some(current) = current else {
            return Err(StoreError::NotFound);
        };

        if cursor > current {
            sqlx::query(
                "UPDATE subscriptions SET acked_cursor = ?1 WHERE plugin = ?2 AND name = ?3",
            )
            .bind(cursor)
            .bind(plugin)
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            tx.commit().await.map_err(db_err)?;
        }

        Ok(())
    }

    async fn delete_subscription(&self, plugin: &str, name: &str) -> StoreResult<()> {
        let mut tx = self.begin_write().await?;

        let result = sqlx::query("DELETE FROM subscriptions WHERE plugin = ?1 AND name = ?2")
            .bind(plugin)
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        if result.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }

        tx.commit().await.map_err(db_err)?;
        Ok(())
    }
}
