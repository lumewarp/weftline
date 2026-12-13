//! Raw YAML shapes.
//!
//! These mirror the file one to one. Nothing here enforces a cross-field rule;
//! [`super::validate`] turns them into [`crate::settings::Settings`] and reports
//! every problem it finds.

use std::collections::BTreeMap;

use serde::Deserialize;
use yaml_serde::Value;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawConfig {
    pub(crate) server: RawServer,
    pub(crate) models: BTreeMap<String, RawModel>,
    pub(crate) plugins: BTreeMap<String, RawPlugin>,
    pub(crate) tools: BTreeMap<String, RawTool>,
    pub(crate) agents: BTreeMap<String, RawAgent>,
    pub(crate) limits: RawLimits,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawServer {
    pub(crate) listen: Option<String>,
    pub(crate) database: Option<String>,
    pub(crate) cancel_grace: Option<String>,
    pub(crate) max_suspend: Option<String>,
    pub(crate) max_message_bytes: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawModel {
    pub(crate) base_url: Option<String>,
    pub(crate) api_key: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) echo_reasoning: Option<bool>,
    pub(crate) vision: Option<bool>,
    pub(crate) idle_timeout: Option<String>,
    pub(crate) total_timeout: Option<String>,
    pub(crate) max_retries: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawPlugin {
    pub(crate) token: Option<String>,
    #[serde(default)]
    pub(crate) allow: Vec<String>,
    #[serde(default)]
    pub(crate) agents: Vec<String>,
    #[serde(default)]
    pub(crate) observe: Vec<String>,
    #[serde(default)]
    pub(crate) context: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawTool {
    pub(crate) url: Option<String>,
    pub(crate) token: Option<String>,
    pub(crate) timeout: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawAgent {
    pub(crate) model: Option<String>,
    pub(crate) prompt: Option<String>,
    pub(crate) max_turns: Option<i64>,
    pub(crate) history_runs: Option<i64>,
    pub(crate) max_tool_result_bytes: Option<i64>,
    #[serde(default)]
    pub(crate) tools: BTreeMap<String, RawAgentTool>,
    #[serde(default)]
    pub(crate) hooks: Vec<RawHook>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawAgentTool {
    pub(crate) replay: Option<String>,
    #[serde(default)]
    pub(crate) bind: BTreeMap<String, Value>,
    pub(crate) timeout: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawHook {
    pub(crate) plugin: Option<String>,
    pub(crate) point: Option<String>,
    pub(crate) mode: Option<String>,
    #[serde(default, rename = "match")]
    pub(crate) match_tools: Option<Vec<String>>,
    pub(crate) timeout: Option<String>,
    pub(crate) on_failure: Option<String>,
    pub(crate) max_added_bytes: Option<i64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawLimits {
    pub(crate) llm: RawLlmLimits,
    pub(crate) queue: RawQueueLimits,
    pub(crate) per_context: Vec<RawPerContext>,
    pub(crate) tools: BTreeMap<String, RawToolLimits>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawLlmLimits {
    pub(crate) concurrency: Option<i64>,
    pub(crate) reserve: BTreeMap<String, i64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RawQueueLimits {
    pub(crate) max: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawPerContext {
    pub(crate) key: Option<String>,
    pub(crate) running: Option<i64>,
    pub(crate) queued: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawToolLimits {
    pub(crate) concurrency: Option<i64>,
}
