//! Interfaces between modules.
//!
//! Who calls whom: `server` -> [`CoreApi`]; `engine` implements it and
//! [`RunExecutor`], using [`Store`], [`LlmClient`], [`ToolProvider`],
//! [`HookRunner`] and [`Scheduler`]; `hooks` uses [`Store`] and [`PluginLink`],
//! which `server` implements.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;

use crate::settings::{PerContextLimit, Replay};
use crate::types::*;

/// Streamed text for connected plugins. Slow readers lose deltas, by design.
pub type DeltaSender = broadcast::Sender<Arc<Delta>>;

/// Released when dropped.
pub type Permit = Box<dyn Send + Sync>;

// ---------------------------------------------------------------- store

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The run is not in a state that allows this step, usually because it was
    /// cancelled meanwhile. Nothing was written.
    #[error("run {0} is not in the expected state")]
    StaleState(RunId),
    #[error("not found")]
    NotFound,
    #[error("database: {0}")]
    Database(#[source] Box<dyn std::error::Error + Send + Sync>),
}

pub type StoreResult<T> = Result<T, StoreError>;

/// Agent-level policy needed to decide whether `when_busy: "steer"` may attach
/// to an active run instead of queueing a new run, and whether image inputs are allowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SteerPolicy {
    pub has_run_before_gate: bool,
    pub max_turns: u32,
    pub model_vision: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum CreateRun {
    Created(Run),
    Steered {
        run_id: RunId,
        status: RunStatus,
    },
    /// `request_id` was accepted before with equal content.
    Duplicate {
        run_id: RunId,
        status: RunStatus,
        steered: Option<bool>,
    },
    /// `request_id` was accepted before with different content.
    Conflict,
    /// An image `blob_id` in `input` was unknown, foreign, or expired.
    BlobNotFound,
    /// The input contains images but the agent's model has `vision: false`.
    VisionDisabled,
    Busy,
    Overloaded,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UploadBlob {
    Created(BlobMeta),
    Overloaded,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CancelRun {
    /// Unknown, or started by another plugin.
    NotFound,
    AlreadyFinished(RunStatus),
    /// It was waiting and is now `cancelled`.
    Cancelled,
    /// It was running and is now `cancelling`; the executor must finish it.
    Cancelling,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolveHook {
    /// Unknown, or belongs to another plugin.
    NotFound,
    AlreadyResolved,
    /// The run was suspended and is now `resuming`.
    Resuming(RunId),
    /// Recorded before the plugin's reply to `hook.call` was; the caller of
    /// that hook picks the decision up.
    Recorded,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SuspendHook {
    /// The run is now `suspended`.
    Suspended,
    /// A decision had already arrived; the run continues.
    AlreadyResolved(HookDecision),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetSession {
    Done,
    Busy,
    NotFound,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpenSubscription {
    /// Continue after this position.
    Open { acked: Cursor },
    /// It exists with another filter.
    Conflict,
}

/// The event log and all run state. The only writer of the database.
///
/// Every method is one transaction and returns after it is durable. A method
/// that changes a run also appends its event in that transaction. Methods that
/// advance a run return [`StoreError::StaleState`] if the run is not in the
/// state named in their description, and then change nothing.
#[async_trait]
pub trait Store: Send + Sync {
    // Admission and control, called for plugins.

    /// Checks in this order: `request_id`, steering / `busy`, queue limits.
    /// Nothing is recorded unless the result is `Created` or `Steered`.
    /// Emits `run.queued` when a new run is created.
    async fn create_run(
        &self,
        new: NewRun,
        queue_max: usize,
        per_context: &[PerContextLimit],
        steer: Option<SteerPolicy>,
    ) -> StoreResult<CreateRun>;

    /// Delivers all pending steered messages for `run_id` into `turn`, emitting
    /// one `run.steered` event per message in arrival order, in one transaction.
    async fn deliver_steered(&self, run_id: &RunId, turn: u32) -> StoreResult<Vec<SteeredMessage>>;

    /// Waiting runs become `cancelled` at once, their open hook is closed and
    /// unfinished calls get a `cancelled` result. Running ones become `cancelling`.
    async fn request_cancel(&self, plugin: &str, run_id: &RunId) -> StoreResult<CancelRun>;

    async fn get_run(&self, plugin: &str, run_id: &RunId) -> StoreResult<Option<RunView>>;

    /// Later runs no longer see earlier history.
    async fn reset_session(&self, session: &SessionKey) -> StoreResult<ResetSession>;

    // The agent loop.

    /// `queued` or `resuming` -> `running`. Emits `run.started` or `run.resumed`.
    async fn begin_run(&self, run_id: &RunId) -> StoreResult<()>;

    async fn load_run(&self, run_id: &RunId) -> StoreResult<RunState>;

    /// The newest `limit` finished runs accepted before `run` in its session
    /// and after the last reset, oldest first.
    async fn history(&self, run: &Run, limit: u32) -> StoreResult<Vec<PastRun>>;

    /// Stores a new unused image blob after pruning expired unused blobs and
    /// enforcing the per-plugin 100 MiB unused blob limit.
    async fn upload_blob(
        &self,
        plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
        now: Timestamp,
    ) -> StoreResult<UploadBlob>;

    /// Loads metadata (no bytes) for the given blob IDs.
    async fn blob_metadata(
        &self,
        blob_ids: &[BlobId],
    ) -> StoreResult<std::collections::HashMap<BlobId, BlobMeta>>;

    /// Loads image bytes ONLY for the requested blob IDs.
    async fn load_blobs(
        &self,
        blob_ids: &[BlobId],
    ) -> StoreResult<std::collections::HashMap<BlobId, ToolImage>>;

    /// Loads metadata (no bytes) for tool-result images of `run_id` from turns `>= min_turn`.
    async fn tool_image_metadata(
        &self,
        run_id: &RunId,
        min_turn: u32,
    ) -> StoreResult<Vec<ToolImageMeta>>;

    /// Loads bytes ONLY for the selected `(call_id, position)` tool-result images.
    async fn load_selected_tool_images(
        &self,
        keys: &[(CallId, usize)],
    ) -> StoreResult<std::collections::BTreeMap<CallId, Vec<ToolImage>>>;

    /// Loads the session's current conversation replacement, if any.
    async fn session_replacement(
        &self,
        session: &SessionKey,
    ) -> StoreResult<Option<SessionReplacement>>;

    /// Usage of the session's newest stored reply from an earlier finished run
    /// after the latest session reset; `None` if there is none or its usage was unknown.
    async fn latest_session_usage(&self, run: &Run) -> StoreResult<Option<Usage>>;

    /// Transaction 2a. `running`. Keeps the first value if called twice.
    async fn freeze_injections(&self, run_id: &RunId, injections: &Injections) -> StoreResult<()>;

    /// Transaction 2b. `running`.
    async fn finish_before(&self, run_id: &RunId) -> StoreResult<()>;

    /// Transaction 3. `running`. Stores the reply with a new [`CallId`] for
    /// each call. Always emits `model.completed`, followed by
    /// `message.completed` if there is text.
    async fn record_reply(
        &self,
        run_id: &RunId,
        turn: u32,
        message_id: &MessageId,
        reply: &ChatReply,
    ) -> StoreResult<Turn>;

    /// Transaction 4a. `running`, call `Pending`. Keeps the first value if
    /// called twice and returns the stored one. `bound` is kept to notice
    /// that the configuration changed before the call runs.
    async fn freeze_arguments(
        &self,
        call_id: &CallId,
        arguments: &JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<JsonObject>;

    /// Transaction 4b. `running`, call `Pending` with frozen arguments.
    /// Emits `tool.started`. `tool` is the qualified name for the event;
    /// `replay` decides what may happen if core dies before the result.
    async fn start_tool(
        &self,
        call_id: &CallId,
        tool: &QualifiedTool,
        replay: Replay,
    ) -> StoreResult<()>;

    /// Transaction 5. `running` or `cancelling`, call not `Done`. `tool` is
    /// the qualified name, or what the model wrote if there is no such tool.
    /// Emits `tool.completed`.
    async fn finish_tool(
        &self,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
    ) -> StoreResult<()>;

    /// `running` with no unfinished call. Emits `run.completed` with the text
    /// of the last turn.
    async fn complete_run(&self, run_id: &RunId) -> StoreResult<()>;

    /// `running`. Unfinished calls get a `cancelled` result, or `unknown` if
    /// started. Emits `run.failed`.
    async fn fail_run(&self, run_id: &RunId, error: &RunError) -> StoreResult<()>;

    /// `cancelling`. Unfinished calls as in [`Store::fail_run`]. Emits `run.cancelled`.
    async fn finish_cancel(&self, run_id: &RunId) -> StoreResult<()>;

    // Hooks.

    /// `running`. Returns the existing record for this slot or creates one in
    /// state `Calling`.
    async fn open_hook(&self, slot: &HookSlot) -> StoreResult<HookRecord>;

    /// `running`, hook `Calling` or `Resolved`. `Calling` becomes `Suspended`
    /// and the run `suspended`. Emits `run.suspended`.
    async fn suspend_hook(
        &self,
        hook_id: &HookId,
        expires_at: Timestamp,
    ) -> StoreResult<SuspendHook>;

    /// Records the outcome of an immediate reply or failure and returns the
    /// decision that stands: an earlier `hook.resolve` wins.
    async fn settle_hook(
        &self,
        hook_id: &HookId,
        decision: &HookDecision,
    ) -> StoreResult<HookDecision>;

    /// Marks a `model.before` hook as answered and, when `replacement` is
    /// `Some`, stores it on the session in the same SQLite transaction.
    async fn finish_model_before(
        &self,
        hook_id: &HookId,
        replacement: Option<&SessionReplacement>,
    ) -> StoreResult<()>;

    /// A plugin's `hook.resolve`. At or after the expiry the answer is
    /// `AlreadyResolved` and nothing changes; [`Store::expire_hooks`] does that.
    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: &HookDecision,
        by: Option<&str>,
        now: Timestamp,
    ) -> StoreResult<ResolveHook>;

    /// Blocks every suspended hook whose time is up and returns the runs that
    /// are now `resuming` because of it.
    async fn expire_hooks(&self, now: Timestamp) -> StoreResult<Vec<RunId>>;

    async fn next_expiry(&self) -> StoreResult<Option<Timestamp>>;

    // Recovery.

    /// All runs that are not finished, in order of acceptance.
    async fn unfinished_runs(&self) -> StoreResult<Vec<Run>>;

    // Events.

    /// Follows the newest committed cursor.
    fn watch_cursor(&self) -> watch::Receiver<Cursor>;

    /// Events after `after` visible to `plugin`, at most `limit`.
    async fn read_events(
        &self,
        plugin: &str,
        filter: &EventFilter,
        after: Cursor,
        limit: u32,
    ) -> StoreResult<EventBatch>;

    /// Creates the subscription at the log's end or start, or reopens it.
    /// `filter` is compared as canonical text.
    async fn open_subscription(
        &self,
        plugin: &str,
        name: &str,
        filter: &str,
        from: SubscribeFrom,
    ) -> StoreResult<OpenSubscription>;

    /// Moves the position forward; an older cursor is ignored.
    async fn ack(&self, plugin: &str, name: &str, cursor: Cursor) -> StoreResult<()>;

    async fn delete_subscription(&self, plugin: &str, name: &str) -> StoreResult<()>;
}

// ---------------------------------------------------------------- LLM

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LlmError {
    #[error("cancelled")]
    Cancelled,
    #[error("the conversation is too long for the model: {0}")]
    ContextTooLong(String),
    /// Retrying is pointless or was exhausted. Never contains credentials.
    #[error("{0}")]
    Failed(String),
}

#[async_trait]
pub trait LlmClient: Send + Sync {
    /// Streams one reply. `on_text` receives each new piece of visible text.
    /// Retries internally, but never after any output arrived.
    async fn chat(
        &self,
        request: ChatRequest,
        on_text: &(dyn for<'a> Fn(&'a str) + Send + Sync),
        cancel: &CancellationToken,
    ) -> Result<ChatReply, LlmError>;
}

// ---------------------------------------------------------------- tools

#[derive(Clone, Debug)]
pub struct ToolInvocation {
    pub agent: String,
    pub tool: QualifiedTool,
    pub run_id: RunId,
    pub call_id: CallId,
    /// Arguments from the model, after hooks.
    pub arguments: JsonObject,
    /// Filled in last and wins over `arguments`.
    pub bound: JsonObject,
    /// Whether the agent's model accepts tool-result images (`vision: true`).
    pub accept_images: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("context has no value for {0}")]
pub struct MissingContext(pub ContextKey);

#[async_trait]
pub trait ToolProvider: Send + Sync {
    /// The agent's allowed tools that are reachable now, without bound
    /// parameters. A server that is down only loses its own tools.
    async fn specs(&self, agent: &str) -> Vec<ToolSpec>;

    /// Values for the tool's bound parameters. `Omit` parameters are absent.
    fn bound(
        &self,
        agent: &str,
        tool: &QualifiedTool,
        run: &Run,
    ) -> Result<JsonObject, MissingContext>;

    /// Runs the tool and waits for its result, at most the configured timeout.
    /// Any bound parameter in `arguments`, `Omit` ones included, is dropped.
    ///
    /// `Error` means the tool reported an error or certainly did not run.
    /// Whenever that is uncertain the outcome is `Unknown`. After `cancel`
    /// fires the server is told, and the result is `Unknown` unless it arrives
    /// within `cancel_grace`.
    async fn call(&self, invocation: ToolInvocation, cancel: &CancellationToken) -> ToolResult;
}

// ---------------------------------------------------------------- hooks

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HookCallError {
    #[error("no answer within the timeout")]
    Timeout,
    #[error("invalid answer: {0}")]
    Invalid(String),
}

/// Delivers `hook.call` to a connected plugin.
#[async_trait]
pub trait PluginLink: Send + Sync {
    /// Waits for the plugin to (re)connect and resends after a disconnect,
    /// always with the same `hook_id`, until `timeout` has passed in total.
    async fn call_hook(
        &self,
        plugin: &str,
        call: HookCall,
        timeout: Duration,
    ) -> Result<HookReply, HookCallError>;
}

#[derive(Clone, Debug, PartialEq)]
pub enum RunBefore {
    Proceed(Injections),
    Blocked {
        reason: String,
    },
    /// The run is stored as `suspended`.
    Suspended,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ToolBefore {
    /// Run the tool with exactly these arguments.
    Proceed(JsonObject),
    Blocked {
        reason: String,
    },
    /// The run is stored as `suspended`.
    Suspended,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ModelBefore {
    Proceed {
        replacement: Option<SessionReplacement>,
        /// True when at least one hook in this pass stored a new replacement.
        replaced_any: bool,
    },
    Blocked {
        reason: String,
    },
}

/// Runs an agent's hooks in order: all mutate hooks, freeze, then gates.
///
/// Methods may be called again for the same run, turn, or call after a restart
/// or suspension. They then use what is already stored instead of asking again.
#[async_trait]
pub trait HookRunner: Send + Sync {
    /// Ends with [`Store::freeze_injections`] done, and `finish_before` too if
    /// it returns `Proceed`.
    /// A mutate hook that blocks freezes nothing: if core dies before the block
    /// is stored, that hook must be asked again, not skipped.
    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore>;

    /// Runs `model.before` mutate hooks for `(turn_number, reason)` in config
    /// order. Each accepted replacement commits with its hook's answered mark.
    async fn model_before(
        &self,
        state: &RunState,
        turn_number: u32,
        reason: ModelBeforeReason,
        history: &[PastRun],
        usage: Option<Usage>,
    ) -> StoreResult<ModelBefore>;

    /// Reads one page of the conversation exposed to an open `model.before` hook.
    fn read_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        after: Option<&str>,
        max_message_bytes: usize,
    ) -> Result<HookReadPage, ApiError>;

    /// Ends with [`Store::freeze_arguments`] done. The same exception applies.
    async fn tool_before(
        &self,
        run: &Run,
        call: &ToolCall,
        tool: &QualifiedTool,
        arguments: JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<ToolBefore>;
}

// ---------------------------------------------------------------- scheduling

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunExit {
    /// The run reached a terminal state; its session is free.
    Finished,
    /// The run waits for a decision and keeps its session.
    Suspended,
}

#[async_trait]
pub trait RunExecutor: Send + Sync {
    /// Drives a run until it finishes or suspends. The run may be `queued`,
    /// `resuming`, or, after a restart, `running` or `cancelling`. `cancel`
    /// fires when the run should stop; the store already says `cancelling`.
    async fn execute(&self, run: Run, cancel: CancellationToken) -> RunExit;
}

/// Decides when runs execute. Holds no durable state.
#[async_trait]
pub trait Scheduler: Send + Sync {
    /// Accepts a run in any unfinished state. `suspended` runs only claim their
    /// session. A run already known is moved on to its new state: this is how
    /// a suspended run starts `resuming`.
    ///
    /// A decision can arrive while the executor is still returning
    /// [`RunExit::Suspended`]. The run must then execute again, never be lost,
    /// and never execute twice at once.
    fn submit(&self, run: Run);

    /// The store has already recorded the cancellation. A waiting run is
    /// forgotten and frees its session; a running one has its token cancelled.
    fn cancel(&self, run_id: &RunId);

    /// Waits for an LLM slot. Sessions take turns.
    async fn llm_slot(&self, agent: &str, session: &SessionKey) -> Permit;

    async fn tool_slot(&self, server: &str) -> Permit;
}

// ---------------------------------------------------------------- core API

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    #[error("not found")]
    NotFound,
    #[error("{0}")]
    Invalid(String),
    #[error("request_id was used before with different content")]
    Conflict,
    #[error("session is busy")]
    Busy,
    #[error("too many runs are waiting")]
    Overloaded,
    #[error("the hook already has a decision")]
    AlreadyResolved,
    #[error("internal error")]
    Internal,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Accepted {
    pub run_id: RunId,
    pub status: RunStatus,
    pub duplicate: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub steered: Option<bool>,
}

/// What plugins can ask for. The caller has checked permissions and validated
/// the request; `plugin` is the authenticated name.
#[async_trait]
pub trait CoreApi: Send + Sync {
    async fn start_run(&self, new: NewRun) -> Result<Accepted, ApiError>;
    async fn cancel_run(&self, plugin: &str, run_id: &RunId) -> Result<RunStatus, ApiError>;
    async fn get_run(&self, plugin: &str, run_id: &RunId) -> Result<RunView, ApiError>;
    async fn reset_session(&self, session: &SessionKey) -> Result<(), ApiError>;
    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: HookDecision,
        by: Option<String>,
    ) -> Result<(), ApiError>;
    async fn read_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        after: Option<&str>,
        max_message_bytes: usize,
    ) -> Result<HookReadPage, ApiError>;
    async fn upload_blob(
        &self,
        plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
    ) -> Result<BlobMeta, ApiError>;
}

/// Anything a hook's `data` carries for `model.before`.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct ModelBeforeData<'a> {
    pub turn: u32,
    pub reason: ModelBeforeReason,
    pub usage: Option<Usage>,
    pub conversation: &'a [ConversationReplySummary],
}

/// Anything a hook's `data` carries for `tool.before`.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct ToolBeforeData<'a> {
    pub tool: String,
    pub arguments: &'a JsonObject,
    pub bound: &'a JsonObject,
}

/// Anything a hook's `data` carries for `run.before`. `added` is for gates.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct RunBeforeData<'a> {
    pub input: &'a [InputPart],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub added: Option<&'a Injections>,
}

/// Result value helper for JSON-RPC handlers.
pub fn to_value<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).expect("protocol types always serialize")
}
