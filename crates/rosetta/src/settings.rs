//! Validated configuration. `config` produces it; everything else reads it.
//!
//! These types hold invariants that `config` has already checked: every
//! referenced name exists, reserved slots fit, names use `[a-z0-9_-]+`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use crate::types::{ContextKey, ContextValue, HookMode, HookPoint, QualifiedTool};

/// A credential. `Debug` never prints it.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub server: ServerSettings,
    pub models: BTreeMap<String, ModelSettings>,
    pub plugins: BTreeMap<String, PluginSettings>,
    pub tools: BTreeMap<String, ToolServerSettings>,
    pub agents: BTreeMap<String, AgentSettings>,
    pub limits: LimitSettings,
}

#[derive(Clone, Debug)]
pub struct ServerSettings {
    /// `host:port`. Port 0 picks a free port.
    pub listen: String,
    pub database: PathBuf,
    /// Default 10 s.
    pub cancel_grace: Duration,
    /// Upper bound for `expires_at`. Default 24 h.
    pub max_suspend: Duration,
    /// Largest single plugin message. Default 1 MiB.
    pub max_message_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct ModelSettings {
    /// For example `https://host/v1`; `/chat/completions` is appended.
    pub base_url: String,
    pub api_key: Option<Secret>,
    /// Model name sent to the endpoint.
    pub model: String,
    /// Send `reasoning_content` back on later turns of the same run. Default false.
    pub echo_reasoning: bool,
    /// Keep MCP tool-result images and send them to the model. Default false.
    pub vision: bool,
    /// Longest silence between stream chunks. Default 120 s.
    pub idle_timeout: Duration,
    /// Deadline for one call including retries. Default 15 min.
    pub total_timeout: Duration,
    /// Attempts after the first, only before any output arrived. Default 3.
    pub max_retries: u32,
}

#[derive(Clone, Debug)]
pub struct PluginSettings {
    pub token: Secret,
    pub can_trigger: bool,
    pub can_subscribe: bool,
    pub hooks: BTreeSet<HookPoint>,
    /// Agents this plugin may start runs on.
    pub agents: BTreeSet<String>,
    /// Agents whose runs it may read although another plugin started them.
    pub observe: BTreeSet<String>,
    /// Context keys outside its own namespace that its hooks may see.
    pub context: BTreeSet<ContextKey>,
}

#[derive(Clone, Debug)]
pub struct ToolServerSettings {
    pub url: String,
    /// Sent as `Authorization: Bearer`.
    pub token: Option<Secret>,
    /// Default per-call timeout, 60 s.
    pub timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct AgentSettings {
    /// Key into [`Settings::models`].
    pub model: String,
    /// Prompt text, already read from its file.
    pub prompt: String,
    /// Maximum LLM calls per run. Default 20.
    pub max_turns: u32,
    /// Earlier runs of the session shown to the model. Default 20.
    pub history_runs: u32,
    /// Longest tool result given to the model. Default 64 KiB.
    pub max_tool_result_bytes: usize,
    pub tools: BTreeMap<QualifiedTool, AgentToolSettings>,
    /// In configured order.
    pub hooks: Vec<HookSettings>,
}

#[derive(Clone, Debug)]
pub struct AgentToolSettings {
    pub replay: Replay,
    pub bind: BTreeMap<String, Bind>,
    /// Overrides [`ToolServerSettings::timeout`].
    pub timeout: Option<Duration>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replay {
    /// Never run again when the outcome is unknown.
    Unsafe,
    /// Read-only or idempotent: run again with the same call id.
    Safe,
}

/// How core fills a parameter. Every bound parameter is hidden from the model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bind {
    /// The call fails if the run's context lacks this key.
    Context(ContextKey),
    /// `core.session_id`
    SessionId,
    /// `core.run_id`
    RunId,
    Value(ContextValue),
    Omit,
}

#[derive(Clone, Debug)]
pub struct HookSettings {
    pub plugin: String,
    pub point: HookPoint,
    pub mode: HookMode,
    /// Tools it applies to; `None` is every tool. Only for `tool.before`.
    pub match_tools: Option<BTreeSet<QualifiedTool>>,
    pub timeout: Duration,
    pub on_failure: OnFailure,
    /// Longest text one hook may add in `run.before`. Default 32 KiB.
    pub max_added_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnFailure {
    Continue,
    Block,
}

#[derive(Clone, Debug)]
pub struct LimitSettings {
    /// Concurrent LLM calls. Default 8.
    pub llm_concurrency: usize,
    /// Slots carved out of `llm_concurrency`, by agent.
    pub llm_reserve: BTreeMap<String, usize>,
    /// Runs in state `queued` across all sessions. Default 200.
    pub queue_max: usize,
    pub per_context: Vec<PerContextLimit>,
    /// Concurrent calls by tool server; absent means unlimited.
    pub tool_concurrency: BTreeMap<String, usize>,
}

/// Applies to runs that share the same value for `key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PerContextLimit {
    pub key: ContextKey,
    pub running: usize,
    pub queued: usize,
}
