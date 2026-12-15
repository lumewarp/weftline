//! Domain types shared by every module.

use std::collections::BTreeMap;
use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type JsonObject = serde_json::Map<String, Value>;
pub type Timestamp = DateTime<Utc>;
/// Position in the event log. Increases in commit order.
pub type Cursor = i64;

macro_rules! string_id {
    ($(#[$doc:meta])* $name:ident, $prefix:literal) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            pub fn generate() -> Self {
                Self(format!(concat!($prefix, "_{}"), uuid::Uuid::now_v7().simple()))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

string_id!(RunId, "run");
string_id!(
    /// Stable across replays of the same tool call.
    CallId,
    "call"
);
string_id!(
    /// Stable across redeliveries of the same hook call.
    HookId,
    "hook"
);
string_id!(MessageId, "msg");
string_id!(BlobId, "blob");

/// A session as core knows it: the owning plugin plus the plugin's own name for it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SessionKey {
    pub plugin: String,
    pub name: String,
}

impl fmt::Display for SessionKey {
    /// The public form, `discord/channel-42:user-7`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.plugin, self.name)
    }
}

/// `server.tool`, for example `music.play`. The server name has no dot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QualifiedTool {
    pub server: String,
    pub tool: String,
}

impl QualifiedTool {
    pub fn parse(text: &str) -> Option<Self> {
        let (server, tool) = text.split_once('.')?;
        (!server.is_empty() && !tool.is_empty()).then(|| Self {
            server: server.to_owned(),
            tool: tool.to_owned(),
        })
    }
}

impl fmt::Display for QualifiedTool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.server, self.tool)
    }
}

/// Fully qualified context key, `discord.user_id`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ContextKey(pub String);

impl ContextKey {
    pub fn new(plugin: &str, field: &str) -> Self {
        Self(format!("{plugin}.{field}"))
    }

    /// The plugin that owns this key.
    pub fn namespace(&self) -> &str {
        self.0.split_once('.').map_or("", |(plugin, _)| plugin)
    }
}

impl fmt::Display for ContextKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ContextValue {
    Bool(bool),
    Int(i64),
    Text(String),
}

impl From<&ContextValue> for Value {
    fn from(value: &ContextValue) -> Self {
        match value {
            ContextValue::Bool(v) => Value::from(*v),
            ContextValue::Int(v) => Value::from(*v),
            ContextValue::Text(v) => Value::from(v.as_str()),
        }
    }
}

/// Trusted data about a run, keyed by fully qualified name.
pub type Context = BTreeMap<ContextKey, ContextValue>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InputPart {
    Text { text: String },
    Image { blob_id: BlobId },
}

// ---------------------------------------------------------------- runs

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Queued,
    Running,
    Suspended,
    Resuming,
    Cancelling,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WhenBusy {
    #[default]
    Queue,
    Reject,
    Steer,
}

/// Maximum number of pending steered messages allowed per active run.
pub const MAX_PENDING_STEERED: usize = 32;

/// A user message steered into an active run via `when_busy: "steer"`.
#[derive(Clone, Debug, PartialEq)]
pub struct SteeredMessage {
    pub id: i64,
    pub request_id: String,
    pub input: Vec<InputPart>,
    /// `None` while pending; `Some(turn)` once delivered for that 1-based turn.
    pub delivered_turn: Option<u32>,
}

/// A validated request to start a run.
#[derive(Clone, Debug, PartialEq)]
pub struct NewRun {
    pub plugin: String,
    pub agent: String,
    /// `None` starts a fresh session.
    pub session: Option<String>,
    pub request_id: String,
    /// Canonical form of what the caller sent, before any defaulting. Two
    /// requests with one `request_id` are the same only if these are equal.
    pub fingerprint: String,
    pub input: Vec<InputPart>,
    /// Keys already carry the plugin's namespace.
    pub context: Context,
    pub metadata: Option<Value>,
    pub when_busy: WhenBusy,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Run {
    pub id: RunId,
    /// Order of acceptance. Runs of a session execute in this order.
    pub seq: i64,
    pub agent: String,
    pub session: SessionKey,
    pub input: Vec<InputPart>,
    pub context: Context,
    pub status: RunStatus,
}

/// What `run.get` returns.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RunView {
    pub run_id: RunId,
    pub status: RunStatus,
    pub agent: String,
    pub session: String,
    /// Last assistant text once completed.
    pub text: Option<String>,
    pub error: Option<RunError>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunError {
    pub code: FailureCode,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureCode {
    BlockedByHook,
    MaxTurns,
    ContextTooLong,
    LlmError,
    Internal,
}

/// Text that `run.before` hooks added to a run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Injections {
    #[serde(default)]
    pub instructions: Vec<NamedText>,
    #[serde(default)]
    pub background: Vec<NamedText>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamedText {
    pub name: String,
    pub text: String,
}

/// Everything needed to continue a run. The agent loop derives its next step
/// from this alone, which is what makes a restart safe.
#[derive(Clone, Debug, PartialEq)]
pub struct RunState {
    pub run: Run,
    /// Set once all `run.before` mutate hooks have run, before any gate is asked.
    pub injections: Option<Injections>,
    /// All `run.before` hooks have passed.
    pub before_done: bool,
    /// LLM replies so far, in order.
    pub turns: Vec<Turn>,
    /// Steered messages attached to this run, in arrival order.
    pub steered: Vec<SteeredMessage>,
}

/// One LLM reply and the tool calls it asked for.
#[derive(Clone, Debug, PartialEq)]
pub struct Turn {
    /// Counts from 1.
    pub number: u32,
    pub message_id: MessageId,
    pub text: Option<String>,
    /// Provider reasoning, kept only to send back within the same run.
    pub reasoning: Option<String>,
    pub calls: Vec<ToolCall>,
    pub usage: Option<Usage>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    pub id: CallId,
    /// Name exactly as the model wrote it.
    pub wire_name: String,
    /// Argument text exactly as the model wrote it; may be invalid JSON.
    pub raw_arguments: String,
    pub status: ToolCallStatus,
    /// Set once all `tool.before` mutate hooks have run, before any gate is
    /// asked. Never contains bound parameters.
    pub frozen_arguments: Option<JsonObject>,
    /// The bound parameters a gate was shown, frozen with the arguments.
    pub frozen_bound: Option<JsonObject>,
    /// Whether the call was started as `replay: safe`.
    pub replay_safe: bool,
    /// Set exactly when `status` is `Done`.
    pub result: Option<ToolResult>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallStatus {
    Pending,
    /// `tool.started` is committed; the request may have been sent.
    Started,
    Done,
}

/// Largest decoded single image accepted from an MCP tool or user upload (5 MiB).
pub const MAX_TOOL_IMAGE_BYTES: usize = 5 * 1024 * 1024;
/// Maximum number of images attached to one LLM request (and one tool result / user input).
pub const MAX_REQUEST_IMAGES: usize = 10;
/// Maximum total decoded bytes of images attached to one LLM request (and one tool result).
pub const MAX_REQUEST_IMAGE_BYTES: usize = 12 * 1024 * 1024;
/// Maximum total bytes of unused uploaded blobs retained per plugin (100 MiB).
pub const MAX_UNUSED_BLOB_BYTES_PER_PLUGIN: usize = 100 * 1024 * 1024;
/// Lifetime of an unused uploaded blob before it expires (1 hour).
pub const BLOB_TTL_SECS: i64 = 3600;

/// Normalizes a supported image MIME type (`image/png`, `image/jpeg`, `image/webp`).
pub fn canonical_image_mime(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "image/png" => Some("image/png"),
        "image/jpeg" => Some("image/jpeg"),
        "image/webp" => Some("image/webp"),
        _ => None,
    }
}

/// Checks whether `bytes` start with the magic header for `canonical_mime`.
pub fn matches_image_signature(canonical_mime: &str, bytes: &[u8]) -> bool {
    match canonical_mime {
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(&[0xFF, 0xD8, 0xFF]),
        "image/webp" => bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
        _ => false,
    }
}

/// Metadata of an uploaded image blob (never contains image bytes).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BlobMeta {
    pub blob_id: BlobId,
    pub mime_type: String,
    pub size: usize,
}

/// Metadata of a stored tool-result image (used for size-first budget selection).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolImageMeta {
    pub call_id: CallId,
    pub position: usize,
    pub mime_type: String,
    pub size: usize,
}

/// A validated image returned by an MCP tool.
///
/// `Debug` omits the bytes so image data never leaks into logs or errors.
#[derive(Clone, PartialEq, Eq)]
pub struct ToolImage {
    pub mime_type: String,
    pub data: Vec<u8>,
}

impl fmt::Debug for ToolImage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolImage")
            .field("mime_type", &self.mime_type)
            .field("bytes", &self.data.len())
            .finish()
    }
}

/// Images selected for the next LLM request of a run, grouped by call id.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunImages {
    pub by_call: BTreeMap<CallId, Vec<ToolImage>>,
    /// Number of older images in this run omitted due to per-request limits.
    pub omitted: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResult {
    pub outcome: ToolOutcome,
    /// Text given to the model.
    pub text: String,
    /// Validated images returned by the tool. Never serialized into events or
    /// loaded by `load_run` / `history`.
    #[serde(skip)]
    pub images: Vec<ToolImage>,
}

impl ToolResult {
    pub fn text(outcome: ToolOutcome, text: impl Into<String>) -> Self {
        Self {
            outcome,
            text: text.into(),
            images: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolOutcome {
    Ok,
    Error,
    Blocked,
    Cancelled,
    /// It may or may not have taken effect.
    Unknown,
}

/// One finished run as the model sees it later.
#[derive(Clone, Debug, PartialEq)]
pub struct PastRun {
    pub id: RunId,
    pub seq: i64,
    pub input: Vec<InputPart>,
    pub turns: Vec<Turn>,
    pub steered: Vec<SteeredMessage>,
}

/// Stored conversation replacement for a session, set by a `model.before` hook.
///
/// `Debug` omits the replacement text so conversation content never leaks into logs.
#[derive(Clone, PartialEq, Eq)]
pub struct SessionReplacement {
    pub through_message_id: MessageId,
    pub through_run_seq: i64,
    pub through_turn_number: u32,
    pub text: String,
}

impl fmt::Debug for SessionReplacement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionReplacement")
            .field("through_message_id", &self.through_message_id)
            .field("through_run_seq", &self.through_run_seq)
            .field("through_turn_number", &self.through_turn_number)
            .field("text_bytes", &self.text.len())
            .finish()
    }
}

// ---------------------------------------------------------------- LLM

#[derive(Clone, Debug, PartialEq)]
pub struct ChatRequest {
    /// Key into `Settings::models`.
    pub model: String,
    pub messages: Vec<ChatMessage>,
    pub tools: Vec<ToolSpec>,
}

/// One piece of a multi-part user message sent to the model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UserContentPart {
    Text(String),
    Image(ToolImage),
}

#[derive(Clone, Debug, PartialEq)]
pub enum ChatMessage {
    System(String),
    User(String),
    /// A user message mixing text and inline images in exact order.
    UserParts(Vec<UserContentPart>),
    /// A user message with text followed by inline images (tool-result images).
    UserImages {
        text: String,
        images: Vec<ToolImage>,
    },
    Assistant {
        text: Option<String>,
        reasoning: Option<String>,
        calls: Vec<ModelToolCall>,
    },
    Tool {
        call_id: String,
        text: String,
    },
}

/// A tool call as exchanged with the model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelToolCall {
    /// In requests this is our `CallId`. In replies it is the provider's id,
    /// which core discards in favour of its own.
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ToolSpec {
    pub tool: QualifiedTool,
    /// Name the model sees: `music__play`. Unique within an agent and valid
    /// as an OpenAI function name.
    pub wire_name: String,
    pub description: String,
    /// JSON schema without bound parameters.
    pub parameters: JsonObject,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChatReply {
    pub text: Option<String>,
    pub reasoning: Option<String>,
    pub calls: Vec<ModelToolCall>,
    pub usage: Option<Usage>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    #[serde(default)]
    pub prompt_tokens: Option<u64>,
    #[serde(default)]
    pub completion_tokens: Option<u64>,
    #[serde(default)]
    pub cached_tokens: Option<u64>,
    #[serde(default)]
    pub reasoning_tokens: Option<u64>,
}

// ---------------------------------------------------------------- hooks

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum HookPoint {
    #[serde(rename = "run.before")]
    RunBefore,
    #[serde(rename = "model.before")]
    ModelBefore,
    #[serde(rename = "tool.before")]
    ToolBefore,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelBeforeReason {
    Turn,
    TooLong,
}

impl ModelBeforeReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Turn => "turn",
            Self::TooLong => "too_long",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookMode {
    Mutate,
    Gate,
}

/// Identifies one hook call within a run. Asking twice yields the same `HookId`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HookSlot {
    pub run_id: RunId,
    /// `None` for `run.before` and `model.before`.
    pub call_id: Option<CallId>,
    /// 1-based turn number for `model.before`; `None` for other points.
    pub turn_number: Option<u32>,
    /// Reason for `model.before`; `None` for other points.
    pub reason: Option<ModelBeforeReason>,
    pub plugin: String,
    pub point: HookPoint,
    pub mode: HookMode,
}

/// One model reply entry in `model.before` `data.conversation`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ConversationReplySummary {
    pub message_id: MessageId,
    pub run_id: RunId,
    pub bytes: usize,
}

/// One entry in a `hook.read` response page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HookReadEntry {
    Replacement {
        text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        truncated: Option<bool>,
    },
    Input {
        run_id: RunId,
        input: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        truncated: Option<bool>,
    },
    Reply {
        run_id: RunId,
        message_id: MessageId,
        text: String,
        tool_calls: Vec<HookReadToolCall>,
        #[serde(skip_serializing_if = "Option::is_none")]
        truncated: Option<bool>,
    },
    ToolResult {
        run_id: RunId,
        message_id: MessageId,
        call_id: CallId,
        outcome: ToolOutcome,
        text: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        truncated: Option<bool>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct HookReadToolCall {
    pub call_id: CallId,
    pub tool: String,
    pub arguments: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct HookReadPage {
    pub entries: Vec<HookReadEntry>,
    pub next: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HookRecord {
    pub id: HookId,
    pub slot: HookSlot,
    pub state: HookState,
}

#[derive(Clone, Debug, PartialEq)]
pub enum HookState {
    /// Recorded before it is sent. A decision may already arrive now.
    Calling,
    Suspended {
        expires_at: Timestamp,
    },
    Resolved(HookDecision),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum HookDecision {
    Continue,
    Block { reason: String },
}

impl HookDecision {
    /// The action alone, for logs.
    pub fn as_str(&self) -> &'static str {
        match self {
            HookDecision::Continue => "continue",
            HookDecision::Block { .. } => "block",
        }
    }
}

/// Parameters of `hook.call` on the wire.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct HookCall {
    pub hook_id: HookId,
    pub point: HookPoint,
    pub mode: HookMode,
    pub agent: String,
    pub run_id: RunId,
    pub session: String,
    /// Only keys this plugin may see.
    pub context: Context,
    pub timeout_ms: u64,
    pub data: Value,
}

/// A plugin's answer to `hook.call`. An unknown action fails to parse, which
/// counts as a hook failure.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum HookReply {
    Continue,
    Modify {
        data: Value,
    },
    Block {
        #[serde(default)]
        reason: String,
    },
    Suspend {
        expires_at: Timestamp,
    },
}

// ---------------------------------------------------------------- events

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EventType {
    #[serde(rename = "run.queued")]
    RunQueued,
    #[serde(rename = "run.started")]
    RunStarted,
    #[serde(rename = "run.suspended")]
    RunSuspended,
    #[serde(rename = "run.resumed")]
    RunResumed,
    #[serde(rename = "run.completed")]
    RunCompleted,
    #[serde(rename = "run.failed")]
    RunFailed,
    #[serde(rename = "run.cancelled")]
    RunCancelled,
    #[serde(rename = "run.steered")]
    RunSteered,
    #[serde(rename = "message.completed")]
    MessageCompleted,
    #[serde(rename = "model.completed")]
    ModelCompleted,
    #[serde(rename = "session.reset")]
    SessionReset,
    #[serde(rename = "tool.started")]
    ToolStarted,
    #[serde(rename = "tool.completed")]
    ToolCompleted,
}

impl EventType {
    pub const ALL: [Self; 13] = [
        Self::RunQueued,
        Self::RunStarted,
        Self::RunSuspended,
        Self::RunResumed,
        Self::RunCompleted,
        Self::RunFailed,
        Self::RunCancelled,
        Self::RunSteered,
        Self::MessageCompleted,
        Self::ModelCompleted,
        Self::SessionReset,
        Self::ToolStarted,
        Self::ToolCompleted,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::RunQueued => "run.queued",
            Self::RunStarted => "run.started",
            Self::RunSuspended => "run.suspended",
            Self::RunResumed => "run.resumed",
            Self::RunCompleted => "run.completed",
            Self::RunFailed => "run.failed",
            Self::RunCancelled => "run.cancelled",
            Self::RunSteered => "run.steered",
            Self::MessageCompleted => "message.completed",
            Self::ModelCompleted => "model.completed",
            Self::SessionReset => "session.reset",
            Self::ToolStarted => "tool.started",
            Self::ToolCompleted => "tool.completed",
        }
    }
}

/// A stored event as one particular plugin may see it.
///
/// `data` never holds context, bound parameters or hook additions, so an
/// observer cannot learn them. `metadata` is present only for the plugin that
/// started the run.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Event {
    pub cursor: Cursor,
    #[serde(rename = "type")]
    pub kind: EventType,
    pub time: Timestamp,
    pub agent: String,
    pub session: String,
    pub run_id: Option<RunId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    pub data: Value,
}

/// Streamed text. Never stored.
#[derive(Clone, Debug, PartialEq)]
pub struct Delta {
    pub agent: String,
    pub session: SessionKey,
    pub run_id: RunId,
    pub message_id: MessageId,
    pub turn: u32,
    pub text: String,
}

/// Which stored events a read returns. The caller has already applied the
/// plugin's permissions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventFilter {
    /// Include runs started by the reading plugin.
    pub own: bool,
    /// Include runs of these agents whoever started them.
    pub observe: Vec<String>,
    /// Restrict to these agents; `None` is all.
    pub agents: Option<Vec<String>>,
    /// Restrict to these types; `None` is all.
    pub types: Option<Vec<EventType>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EventBatch {
    pub events: Vec<Event>,
    /// Everything up to here was examined; continue after it. At least the
    /// last returned cursor, and the log's end when nothing more matched.
    pub scanned_to: Cursor,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscribeFrom {
    #[default]
    Now,
    Earliest,
}
