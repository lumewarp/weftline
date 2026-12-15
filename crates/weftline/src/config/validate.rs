//! The single pass from raw YAML to [`Settings`].
//!
//! Every rule records a problem and keeps going, so one run reports everything
//! that is wrong. Messages name the configuration path and never repeat a
//! configured value.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use yaml_serde::Value;

use crate::settings::{
    AgentSettings, AgentToolSettings, Bind, HookSettings, LimitSettings, ModelSettings, OnFailure,
    PerContextLimit, PluginSettings, Replay, Secret, ServerSettings, Settings, ToolServerSettings,
};
use crate::types::{ContextKey, ContextValue, HookMode, HookPoint, QualifiedTool};

use super::ConfigProblem;
use super::raw::{
    RawAgent, RawConfig, RawHook, RawLimits, RawModel, RawPlugin, RawServer, RawTool,
};

const DEFAULT_LISTEN: &str = "127.0.0.1:8787";
const DEFAULT_DATABASE: &str = "weftline.sqlite";
const DEFAULT_CANCEL_GRACE: Duration = Duration::from_secs(10);
const DEFAULT_MAX_SUSPEND: Duration = Duration::from_secs(24 * 60 * 60);
const DEFAULT_MAX_MESSAGE_BYTES: usize = 1024 * 1024;

const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
const DEFAULT_TOTAL_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const DEFAULT_MAX_RETRIES: u32 = 3;

const DEFAULT_TOOL_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_HOOK_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_MAX_ADDED_BYTES: usize = 32 * 1024;
const DEFAULT_MAX_TURNS: u32 = 20;
const DEFAULT_HISTORY_RUNS: u32 = 20;
const DEFAULT_MAX_TOOL_RESULT_BYTES: usize = 64 * 1024;

const DEFAULT_LLM_CONCURRENCY: usize = 8;
const DEFAULT_QUEUE_MAX: usize = 200;

const DURATION_SYNTAX: &str = "must be a duration such as `500ms`, `5s`, `2m` or `1h`";
const DURATION_ZERO: &str = "must be greater than zero";
const BIND_FORMS: &str =
    "must be a context key, `{ value: <string|int|bool> }` or `{ omit: true }`";

pub(super) fn validate(raw: &RawConfig, base_dir: &Path) -> (Settings, Vec<ConfigProblem>) {
    let mut validator = Validator::new(raw, base_dir);
    let server = validator.server(&raw.server);
    let models = validator.models(&raw.models);
    let plugins = validator.plugins(&raw.plugins);
    let tools = validator.tools(&raw.tools);
    let agents = validator.agents(&raw.agents, &plugins);
    let limits = validator.limits(&raw.limits);
    let settings = Settings {
        server,
        models,
        plugins,
        tools,
        agents,
        limits,
    };
    (settings, validator.problems)
}

struct Validator<'a> {
    base_dir: &'a Path,
    problems: Vec<ConfigProblem>,
    plugins: BTreeSet<String>,
    agents: BTreeSet<String>,
    models: BTreeSet<String>,
    tools: BTreeSet<String>,
}

impl<'a> Validator<'a> {
    fn new(raw: &RawConfig, base_dir: &'a Path) -> Self {
        Self {
            base_dir,
            problems: Vec::new(),
            plugins: raw.plugins.keys().cloned().collect(),
            agents: raw.agents.keys().cloned().collect(),
            models: raw.models.keys().cloned().collect(),
            tools: raw.tools.keys().cloned().collect(),
        }
    }

    fn err(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.problems.push(ConfigProblem {
            path: path.into(),
            message: message.into(),
        });
    }

    fn resolve(&self, path: &str) -> PathBuf {
        let path = Path::new(path);
        if path.is_absolute() {
            return path.to_path_buf();
        }
        if self.base_dir.as_os_str().is_empty() || self.base_dir == Path::new(".") {
            return path.to_path_buf();
        }
        self.base_dir.join(path)
    }

    fn name(&mut self, path: &str, name: &str) {
        if !is_valid_name(name) {
            self.err(path, "must match `[a-z0-9_-]+`");
        }
    }

    fn required(&mut self, path: &str, value: Option<&str>) -> Option<String> {
        match value {
            None => {
                self.err(path, "is required");
                None
            }
            Some("") => {
                self.err(path, "must not be empty");
                None
            }
            Some(value) => Some(value.to_owned()),
        }
    }

    fn count_usize(&mut self, path: &str, value: Option<i64>, default: usize) -> usize {
        match value {
            None => default,
            Some(value) => self.positive_usize(path, value).unwrap_or(default),
        }
    }

    fn required_count_usize(&mut self, path: &str, value: Option<i64>) -> usize {
        match value {
            None => {
                self.err(path, "is required");
                0
            }
            Some(value) => self.positive_usize(path, value).unwrap_or(0),
        }
    }

    fn positive_usize(&mut self, path: &str, value: i64) -> Option<usize> {
        if value < 1 {
            self.err(path, "must be at least 1");
            return None;
        }
        match usize::try_from(value) {
            Ok(value) => Some(value),
            Err(_) => {
                self.err(path, "is too large");
                None
            }
        }
    }

    fn count_u32(&mut self, path: &str, value: Option<i64>, default: u32) -> u32 {
        match value {
            None => default,
            Some(value) if value < 1 => {
                self.err(path, "must be at least 1");
                default
            }
            Some(value) => match u32::try_from(value) {
                Ok(value) => value,
                Err(_) => {
                    self.err(path, "is too large");
                    default
                }
            },
        }
    }

    /// Like [`Self::count_u32`] for settings where zero means "none".
    fn count_u32_or_zero(&mut self, path: &str, value: Option<i64>, default: u32) -> u32 {
        match value {
            Some(0) => 0,
            other => self.count_u32(path, other, default),
        }
    }

    fn duration(&mut self, path: &str, value: Option<&str>, default: Duration) -> Duration {
        match value {
            None => default,
            Some(text) => match parse_duration(text) {
                Ok(duration) => duration,
                Err(message) => {
                    self.err(path, message);
                    default
                }
            },
        }
    }

    fn url(&mut self, path: &str, value: Option<&str>) -> String {
        match value {
            None => {
                self.err(path, "is required");
                String::new()
            }
            Some(url) if is_http_url(url) => url.to_owned(),
            Some(_) => {
                self.err(path, "must be an http or https URL");
                String::new()
            }
        }
    }

    fn qualified(&mut self, path: &str, value: &str) -> Option<QualifiedTool> {
        match QualifiedTool::parse(value) {
            Some(tool) => Some(tool),
            None => {
                self.err(path, "must be a tool name such as `server.tool`");
                None
            }
        }
    }

    fn context_key(&mut self, path: &str, value: &str) -> Option<ContextKey> {
        let key = ContextKey(value.to_owned());
        let namespace = key.namespace();
        if namespace.is_empty() {
            self.err(
                path,
                "must be a qualified context key such as `discord.user_id`",
            );
            return None;
        }
        if !self.plugins.contains(namespace) {
            self.err(path, "refers to a context key of an unknown plugin");
            return None;
        }
        Some(key)
    }

    fn bind(&mut self, path: &str, value: &Value) -> Option<Bind> {
        match value {
            Value::String(text) => self.bind_key(path, text),
            Value::Mapping(map) if map.len() == 1 => {
                let (key, value) = map.iter().next()?;
                match key.as_str() {
                    Some("value") => self.bind_value(path, value),
                    Some("omit") => match value {
                        Value::Bool(true) => Some(Bind::Omit),
                        _ => {
                            self.err(path, "`omit` must be `true`");
                            None
                        }
                    },
                    _ => {
                        self.err(path, BIND_FORMS);
                        None
                    }
                }
            }
            _ => {
                self.err(path, BIND_FORMS);
                None
            }
        }
    }

    fn bind_key(&mut self, path: &str, value: &str) -> Option<Bind> {
        match value {
            "core.session_id" => Some(Bind::SessionId),
            "core.run_id" => Some(Bind::RunId),
            _ if value.starts_with("core.") => {
                self.err(
                    path,
                    "only `core.session_id` and `core.run_id` are available in the `core` namespace",
                );
                None
            }
            _ => self.context_key(path, value).map(Bind::Context),
        }
    }

    fn bind_value(&mut self, path: &str, value: &Value) -> Option<Bind> {
        match value {
            Value::String(text) => Some(Bind::Value(ContextValue::Text(text.clone()))),
            Value::Bool(value) => Some(Bind::Value(ContextValue::Bool(*value))),
            Value::Number(number) => match number.as_i64() {
                Some(value) => Some(Bind::Value(ContextValue::Int(value))),
                None => {
                    self.err(path, "`value` must be a string, integer or boolean");
                    None
                }
            },
            _ => {
                self.err(path, "`value` must be a string, integer or boolean");
                None
            }
        }
    }

    fn server(&mut self, raw: &RawServer) -> ServerSettings {
        let listen = match raw.listen.as_deref() {
            None => DEFAULT_LISTEN.to_owned(),
            Some("") => {
                self.err("server.listen", "must not be empty");
                DEFAULT_LISTEN.to_owned()
            }
            Some(value) => {
                // Host names are allowed, so only the shape is checked here.
                let valid = value
                    .rsplit_once(':')
                    .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok());
                if !valid {
                    self.err("server.listen", "must be `host:port`");
                }
                value.to_owned()
            }
        };
        let database = match raw.database.as_deref() {
            None => self.resolve(DEFAULT_DATABASE),
            Some("") => {
                self.err("server.database", "must not be empty");
                self.resolve(DEFAULT_DATABASE)
            }
            Some(value) => self.resolve(value),
        };
        ServerSettings {
            listen,
            database,
            cancel_grace: self.duration(
                "server.cancel_grace",
                raw.cancel_grace.as_deref(),
                DEFAULT_CANCEL_GRACE,
            ),
            max_suspend: self.duration(
                "server.max_suspend",
                raw.max_suspend.as_deref(),
                DEFAULT_MAX_SUSPEND,
            ),
            max_message_bytes: self.count_usize(
                "server.max_message_bytes",
                raw.max_message_bytes,
                DEFAULT_MAX_MESSAGE_BYTES,
            ),
        }
    }

    fn models(&mut self, raw: &BTreeMap<String, RawModel>) -> BTreeMap<String, ModelSettings> {
        let mut models = BTreeMap::new();
        for (name, model) in raw {
            let path = format!("models.{name}");
            self.name(&path, name);
            let base_url = self.url(&format!("{path}.base_url"), model.base_url.as_deref());
            let model_name = self
                .required(&format!("{path}.model"), model.model.as_deref())
                .unwrap_or_default();
            let settings = ModelSettings {
                base_url,
                api_key: model.api_key.clone().map(Secret::new),
                model: model_name,
                echo_reasoning: model.echo_reasoning.unwrap_or(false),
                vision: model.vision.unwrap_or(false),
                idle_timeout: self.duration(
                    &format!("{path}.idle_timeout"),
                    model.idle_timeout.as_deref(),
                    DEFAULT_IDLE_TIMEOUT,
                ),
                total_timeout: self.duration(
                    &format!("{path}.total_timeout"),
                    model.total_timeout.as_deref(),
                    DEFAULT_TOTAL_TIMEOUT,
                ),
                max_retries: self.count_u32_or_zero(
                    &format!("{path}.max_retries"),
                    model.max_retries,
                    DEFAULT_MAX_RETRIES,
                ),
            };
            models.insert(name.clone(), settings);
        }
        models
    }

    fn plugins(&mut self, raw: &BTreeMap<String, RawPlugin>) -> BTreeMap<String, PluginSettings> {
        let mut plugins = BTreeMap::new();
        let mut seen_tokens = BTreeMap::new();
        for (name, plugin) in raw {
            let path = format!("plugins.{name}");
            self.name(&path, name);
            if name == "core" {
                self.err(&path, "is reserved");
            }
            let token = match plugin.token.as_deref() {
                None => {
                    self.err(format!("{path}.token"), "is required");
                    Secret::new(String::new())
                }
                Some(value) => {
                    if value.chars().count() < 16 {
                        self.err(format!("{path}.token"), "must be at least 16 characters");
                    }
                    if let Some(other) = seen_tokens.insert(value.to_owned(), name.clone()) {
                        self.err(
                            format!("{path}.token"),
                            format!("must differ from the token of plugin `{other}`"),
                        );
                    }
                    Secret::new(value)
                }
            };
            let (can_trigger, can_subscribe, hooks) = self.allow(&path, &plugin.allow);
            let mut agents = BTreeSet::new();
            for (index, agent) in plugin.agents.iter().enumerate() {
                if self.agents.contains(agent) {
                    agents.insert(agent.clone());
                } else {
                    self.err(
                        format!("{path}.agents.{index}"),
                        "refers to an unknown agent",
                    );
                }
            }
            let mut observe = BTreeSet::new();
            for (index, agent) in plugin.observe.iter().enumerate() {
                if self.agents.contains(agent) {
                    observe.insert(agent.clone());
                } else {
                    self.err(
                        format!("{path}.observe.{index}"),
                        "refers to an unknown agent",
                    );
                }
            }
            let mut context = BTreeSet::new();
            for (index, key) in plugin.context.iter().enumerate() {
                if let Some(key) = self.context_key(&format!("{path}.context.{index}"), key) {
                    context.insert(key);
                }
            }
            plugins.insert(
                name.clone(),
                PluginSettings {
                    token,
                    can_trigger,
                    can_subscribe,
                    hooks,
                    agents,
                    observe,
                    context,
                },
            );
        }
        plugins
    }

    fn allow(&mut self, path: &str, entries: &[String]) -> (bool, bool, BTreeSet<HookPoint>) {
        let mut can_trigger = false;
        let mut can_subscribe = false;
        let mut hooks = BTreeSet::new();
        for (index, entry) in entries.iter().enumerate() {
            let entry_path = format!("{path}.allow.{index}");
            match entry.as_str() {
                "trigger" => can_trigger = true,
                "subscribe" => can_subscribe = true,
                "hook:run.before" => {
                    hooks.insert(HookPoint::RunBefore);
                }
                "hook:tool.before" => {
                    hooks.insert(HookPoint::ToolBefore);
                }
                "hook:model.before" => {
                    hooks.insert(HookPoint::ModelBefore);
                }
                _ => self.err(
                    entry_path,
                    "must be one of `trigger`, `subscribe`, `hook:run.before`, `hook:model.before` or `hook:tool.before`",
                ),
            }
        }
        (can_trigger, can_subscribe, hooks)
    }

    fn tools(&mut self, raw: &BTreeMap<String, RawTool>) -> BTreeMap<String, ToolServerSettings> {
        let mut tools = BTreeMap::new();
        for (name, tool) in raw {
            let path = format!("tools.{name}");
            self.name(&path, name);
            let settings = ToolServerSettings {
                url: self.url(&format!("{path}.url"), tool.url.as_deref()),
                token: tool.token.clone().map(Secret::new),
                timeout: self.duration(
                    &format!("{path}.timeout"),
                    tool.timeout.as_deref(),
                    DEFAULT_TOOL_TIMEOUT,
                ),
            };
            tools.insert(name.clone(), settings);
        }
        tools
    }

    fn agents(
        &mut self,
        raw: &BTreeMap<String, RawAgent>,
        plugins: &BTreeMap<String, PluginSettings>,
    ) -> BTreeMap<String, AgentSettings> {
        let mut agents = BTreeMap::new();
        for (name, agent) in raw {
            let path = format!("agents.{name}");
            self.name(&path, name);
            let model = self
                .required(&format!("{path}.model"), agent.model.as_deref())
                .unwrap_or_default();
            if !model.is_empty() && !self.models.contains(&model) {
                self.err(format!("{path}.model"), "refers to an unknown model");
            }
            let prompt = self.prompt(&path, agent.prompt.as_deref());
            let mut tools = BTreeMap::new();
            for (tool_name, tool) in &agent.tools {
                let tool_path = format!("{path}.tools.{tool_name}");
                let Some(qualified) = QualifiedTool::parse(tool_name) else {
                    self.err(tool_path, "must be a tool name such as `server.tool`");
                    continue;
                };
                if !self.tools.contains(&qualified.server) {
                    self.err(&tool_path, "refers to an unknown tool server");
                }
                let replay = match tool.replay.as_deref() {
                    None | Some("unsafe") => Replay::Unsafe,
                    Some("safe") => Replay::Safe,
                    Some(_) => {
                        self.err(format!("{tool_path}.replay"), "must be `safe` or `unsafe`");
                        Replay::Unsafe
                    }
                };
                let mut bind = BTreeMap::new();
                for (parameter, value) in &tool.bind {
                    let bind_path = format!("{tool_path}.bind.{parameter}");
                    if let Some(binding) = self.bind(&bind_path, value) {
                        bind.insert(parameter.clone(), binding);
                    }
                }
                let timeout = tool.timeout.as_deref().map(|text| {
                    self.duration(&format!("{tool_path}.timeout"), Some(text), Duration::ZERO)
                });
                tools.insert(
                    qualified,
                    AgentToolSettings {
                        replay,
                        bind,
                        timeout,
                    },
                );
            }
            let hooks = self.hooks(&path, &agent.hooks, &tools, plugins);
            agents.insert(
                name.clone(),
                AgentSettings {
                    model,
                    prompt,
                    max_turns: self.count_u32(
                        &format!("{path}.max_turns"),
                        agent.max_turns,
                        DEFAULT_MAX_TURNS,
                    ),
                    history_runs: self.count_u32_or_zero(
                        &format!("{path}.history_runs"),
                        agent.history_runs,
                        DEFAULT_HISTORY_RUNS,
                    ),
                    max_tool_result_bytes: self.count_usize(
                        &format!("{path}.max_tool_result_bytes"),
                        agent.max_tool_result_bytes,
                        DEFAULT_MAX_TOOL_RESULT_BYTES,
                    ),
                    tools,
                    hooks,
                },
            );
        }
        agents
    }

    fn prompt(&mut self, path: &str, value: Option<&str>) -> String {
        let prompt_path = format!("{path}.prompt");
        let Some(value) = self.required(&prompt_path, value) else {
            return String::new();
        };
        match std::fs::read_to_string(self.resolve(&value)) {
            Ok(text) => text,
            Err(error) => {
                self.err(&prompt_path, format!("cannot read prompt file: {error}"));
                String::new()
            }
        }
    }

    fn hooks(
        &mut self,
        path: &str,
        raw: &[RawHook],
        tools: &BTreeMap<QualifiedTool, AgentToolSettings>,
        plugins: &BTreeMap<String, PluginSettings>,
    ) -> Vec<HookSettings> {
        let mut hooks = Vec::new();
        let mut seen = BTreeSet::new();
        for (index, hook) in raw.iter().enumerate() {
            let hook_path = format!("{path}.hooks.{index}");
            let plugin = self.required(&format!("{hook_path}.plugin"), hook.plugin.as_deref());
            if let Some(plugin) = &plugin
                && !self.plugins.contains(plugin)
            {
                self.err(format!("{hook_path}.plugin"), "refers to an unknown plugin");
            }
            let point = match hook.point.as_deref() {
                Some("run.before") => Some(HookPoint::RunBefore),
                Some("model.before") => Some(HookPoint::ModelBefore),
                Some("tool.before") => Some(HookPoint::ToolBefore),
                Some(_) => {
                    self.err(
                        format!("{hook_path}.point"),
                        "must be `run.before`, `model.before` or `tool.before`",
                    );
                    None
                }
                None => {
                    self.err(format!("{hook_path}.point"), "is required");
                    None
                }
            };
            let mode = match hook.mode.as_deref() {
                Some("mutate") => Some(HookMode::Mutate),
                Some("gate") => {
                    if point == Some(HookPoint::ModelBefore) {
                        self.err(
                            format!("{hook_path}.mode"),
                            "`gate` mode for `model.before` is reserved",
                        );
                        None
                    } else {
                        Some(HookMode::Gate)
                    }
                }
                Some(_) => {
                    self.err(format!("{hook_path}.mode"), "must be `mutate` or `gate`");
                    None
                }
                None => {
                    self.err(format!("{hook_path}.mode"), "is required");
                    None
                }
            };
            let match_tools = match &hook.match_tools {
                Some(items) => {
                    let mut matches = BTreeSet::new();
                    for (match_index, item) in items.iter().enumerate() {
                        let match_path = format!("{hook_path}.match.{match_index}");
                        if let Some(tool) = self.qualified(&match_path, item) {
                            if !tools.contains_key(&tool) {
                                self.err(match_path, "refers to a tool the agent does not have");
                            }
                            matches.insert(tool);
                        }
                    }
                    Some(matches)
                }
                None => None,
            };
            if match_tools.is_some()
                && matches!(point, Some(point) if point != HookPoint::ToolBefore)
            {
                self.err(
                    format!("{hook_path}.match"),
                    "is only allowed for `tool.before`",
                );
            }
            if let (Some(plugin), Some(point)) = (&plugin, point)
                && let Some(settings) = plugins.get(plugin)
                && !settings.hooks.contains(&point)
            {
                self.err(
                    format!("{hook_path}.plugin"),
                    "does not have the matching `hook:` permission",
                );
            }
            if let (Some(plugin), Some(point), Some(mode)) = (&plugin, point, mode)
                && !seen.insert((plugin.clone(), point, mode))
            {
                self.err(&hook_path, "repeats the same plugin, point and mode");
            }
            let timeout = self.duration(
                &format!("{hook_path}.timeout"),
                hook.timeout.as_deref(),
                DEFAULT_HOOK_TIMEOUT,
            );
            let on_failure = match hook.on_failure.as_deref() {
                Some("continue") => OnFailure::Continue,
                Some("block") => OnFailure::Block,
                Some(_) => {
                    self.err(
                        format!("{hook_path}.on_failure"),
                        "must be `continue` or `block`",
                    );
                    default_on_failure(mode)
                }
                None => default_on_failure(mode),
            };
            let max_added_bytes = self.count_usize(
                &format!("{hook_path}.max_added_bytes"),
                hook.max_added_bytes,
                DEFAULT_MAX_ADDED_BYTES,
            );
            if let (Some(plugin), Some(point), Some(mode)) = (plugin, point, mode) {
                hooks.push(HookSettings {
                    plugin,
                    point,
                    mode,
                    match_tools,
                    timeout,
                    on_failure,
                    max_added_bytes,
                });
            }
        }
        hooks
    }

    fn limits(&mut self, raw: &RawLimits) -> LimitSettings {
        let llm_concurrency = self.count_usize(
            "limits.llm.concurrency",
            raw.llm.concurrency,
            DEFAULT_LLM_CONCURRENCY,
        );
        let mut llm_reserve = BTreeMap::new();
        for (agent, value) in &raw.llm.reserve {
            let path = format!("limits.llm.reserve.{agent}");
            let count = self.count_usize(&path, Some(*value), 1);
            if !self.agents.contains(agent) {
                self.err(&path, "refers to an unknown agent");
            }
            llm_reserve.insert(agent.clone(), count);
        }
        let reserved = llm_reserve
            .values()
            .try_fold(0usize, |total, value| total.checked_add(*value));
        let has_unreserved = self
            .agents
            .iter()
            .any(|agent| !llm_reserve.contains_key(agent));
        match reserved {
            Some(total) if total > llm_concurrency => self.err(
                "limits.llm.reserve",
                "the sum must not exceed `limits.llm.concurrency`",
            ),
            Some(total) if total == llm_concurrency && has_unreserved => self.err(
                "limits.llm.reserve",
                "leaves no slot for an agent without a reserve",
            ),
            None => self.err("limits.llm.reserve", "the sum is too large"),
            _ => {}
        }
        let mut per_context = Vec::new();
        for (index, limit) in raw.per_context.iter().enumerate() {
            let path = format!("limits.per_context.{index}");
            let key = match limit.key.as_deref() {
                Some("") => {
                    self.err(format!("{path}.key"), "must not be empty");
                    None
                }
                Some(value) => self.context_key(&format!("{path}.key"), value),
                None => {
                    self.err(format!("{path}.key"), "is required");
                    None
                }
            };
            let running = self.required_count_usize(&format!("{path}.running"), limit.running);
            let queued = self.required_count_usize(&format!("{path}.queued"), limit.queued);
            if let Some(key) = key {
                per_context.push(PerContextLimit {
                    key,
                    running,
                    queued,
                });
            }
        }
        let mut tool_concurrency = BTreeMap::new();
        for (server, limit) in &raw.tools {
            let path = format!("limits.tools.{server}");
            let concurrency =
                self.required_count_usize(&format!("{path}.concurrency"), limit.concurrency);
            if !self.tools.contains(server) {
                self.err(&path, "refers to an unknown tool server");
            }
            tool_concurrency.insert(server.clone(), concurrency);
        }
        LimitSettings {
            llm_concurrency,
            llm_reserve,
            queue_max: self.count_usize("limits.queue.max", raw.queue.max, DEFAULT_QUEUE_MAX),
            per_context,
            tool_concurrency,
        }
    }
}

fn default_on_failure(mode: Option<HookMode>) -> OnFailure {
    match mode {
        Some(HookMode::Gate) => OnFailure::Block,
        _ => OnFailure::Continue,
    }
}

fn is_valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-'
        })
}

fn is_http_url(url: &str) -> bool {
    let rest = if url
        .get(..7)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("http://"))
    {
        &url[7..]
    } else if url
        .get(..8)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"))
    {
        &url[8..]
    } else {
        return false;
    };
    if rest.is_empty() || rest.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        return false;
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    !authority.is_empty() && authority.chars().any(|ch| ch.is_ascii_alphanumeric())
}

fn parse_duration(text: &str) -> Result<Duration, &'static str> {
    let split = text
        .find(|ch: char| !ch.is_ascii_digit())
        .ok_or(DURATION_SYNTAX)?;
    let (number, unit) = text.split_at(split);
    if number.is_empty() {
        return Err(DURATION_SYNTAX);
    }
    let value: u64 = number.parse().map_err(|_| DURATION_SYNTAX)?;
    let millis = match unit {
        "ms" => value,
        "s" => value.checked_mul(1000).ok_or(DURATION_SYNTAX)?,
        "m" => value.checked_mul(60_000).ok_or(DURATION_SYNTAX)?,
        "h" => value.checked_mul(3_600_000).ok_or(DURATION_SYNTAX)?,
        _ => return Err(DURATION_SYNTAX),
    };
    if millis == 0 {
        return Err(DURATION_ZERO);
    }
    Ok(Duration::from_millis(millis))
}
