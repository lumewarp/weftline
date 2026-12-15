use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use weftline::config::{ConfigError, load, parse};
use weftline::settings::{Bind, OnFailure, Replay, Settings};
use weftline::types::{ContextKey, ContextValue, HookMode, HookPoint, QualifiedTool};

fn parse_in(base_dir: &Path, text: &str, env: &[(&str, &str)]) -> Result<Settings, ConfigError> {
    let env: BTreeMap<String, String> = env
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    parse(text, base_dir, &|name| env.get(name).cloned())
}

fn parse_text(text: &str) -> Result<Settings, ConfigError> {
    parse_in(Path::new("."), text, &[])
}

fn err_text(text: &str) -> String {
    parse_text(text).unwrap_err().to_string()
}

fn dir_with_prompt() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("prompt.md"), "system prompt").unwrap();
    dir
}

fn tool(name: &str) -> QualifiedTool {
    QualifiedTool::parse(name).unwrap()
}

fn bind_config(binding: &str) -> String {
    format!(
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
plugins:
  discord:
    token: 0123456789abcdef
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.call:
        bind:
          session: {binding}
"#
    )
}

fn two_agent_config(reserve: &str, concurrency: usize) -> String {
    format!(
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
agents:
  alpha:
    model: main
    prompt: prompt.md
  beta:
    model: main
    prompt: prompt.md
limits:
  llm:
    concurrency: {concurrency}
    reserve:
{reserve}
"#
    )
}

#[test]
fn empty_config_uses_defaults() {
    for text in ["", "{}", "null"] {
        let settings = parse_text(text).unwrap_or_else(|error| panic!("{text:?}: {error}"));
        assert_eq!(settings.server.listen, "127.0.0.1:8787");
        assert_eq!(settings.server.database, PathBuf::from("weftline.sqlite"));
        assert_eq!(settings.server.cancel_grace, Duration::from_secs(10));
        assert_eq!(settings.server.max_suspend, Duration::from_secs(86_400));
        assert_eq!(settings.server.max_message_bytes, 1_048_576);
        assert_eq!(settings.limits.llm_concurrency, 8);
        assert_eq!(settings.limits.queue_max, 200);
        assert!(settings.limits.llm_reserve.is_empty());
        assert!(settings.limits.per_context.is_empty());
        assert!(settings.limits.tool_concurrency.is_empty());
        assert!(settings.models.is_empty());
        assert!(settings.plugins.is_empty());
        assert!(settings.tools.is_empty());
        assert!(settings.agents.is_empty());
    }
}

#[test]
fn full_config_uses_every_field() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("prompts")).unwrap();
    std::fs::write(
        dir.path().join("prompts/assistant.md"),
        "You are concise.\n",
    )
    .unwrap();
    let text = r#"
server:
  listen: 0.0.0.0:9000
  database: data/state.sqlite
  cancel_grace: 250ms
  max_suspend: 1h
  max_message_bytes: 2048

models:
  main:
    base_url: https://api.example.com/v1
    api_key: sk-secret-value
    model: gpt-4o-mini
    echo_reasoning: true
    vision: true
    idle_timeout: 30s
    total_timeout: 2m
    max_retries: 0

plugins:
  bot:
    token: 0123456789abcdef
    allow: [trigger, subscribe, "hook:run.before", "hook:tool.before"]
    agents: [assistant]
    observe: [assistant]
    context: [approval.user_id]
  approval:
    token: fedcba9876543210
    allow: [subscribe, "hook:tool.before"]
    agents: []
    observe: []
    context: []

tools:
  demo:
    url: http://127.0.0.1:8000/mcp
    token: tool-secret
    timeout: 45s

agents:
  assistant:
    model: main
    prompt: prompts/assistant.md
    max_turns: 7
    history_runs: 0
    max_tool_result_bytes: 4096
    tools:
      demo.lookup:
        replay: safe
        timeout: 10s
      demo.deploy:
        bind:
          user: bot.user_id
          session: core.session_id
          run: core.run_id
          region:
            value: tw
          attempts:
            value: 3
          enabled:
            value: true
          workspace:
            omit: true
    hooks:
      - plugin: bot
        point: run.before
        mode: mutate
        timeout: 2s
        on_failure: continue
        max_added_bytes: 1024
      - plugin: approval
        point: tool.before
        mode: gate
        match: [demo.deploy]
        timeout: 9s
        on_failure: block
        max_added_bytes: 2048

limits:
  llm:
    concurrency: 6
    reserve:
      assistant: 2
  queue:
    max: 50
  per_context:
    - key: approval.user_id
      running: 2
      queued: 10
  tools:
    demo:
      concurrency: 3
"#;
    let settings = parse_in(dir.path(), text, &[]).unwrap();

    assert_eq!(settings.server.listen, "0.0.0.0:9000");
    assert_eq!(
        settings.server.database,
        dir.path().join("data/state.sqlite")
    );
    assert_eq!(settings.server.cancel_grace, Duration::from_millis(250));
    assert_eq!(settings.server.max_suspend, Duration::from_secs(3600));
    assert_eq!(settings.server.max_message_bytes, 2048);

    let model = &settings.models["main"];
    assert_eq!(model.base_url, "https://api.example.com/v1");
    assert_eq!(model.api_key.as_ref().unwrap().expose(), "sk-secret-value");
    assert_eq!(model.model, "gpt-4o-mini");
    assert!(model.echo_reasoning);
    assert!(model.vision);
    assert_eq!(model.idle_timeout, Duration::from_secs(30));
    assert_eq!(model.total_timeout, Duration::from_secs(120));
    assert_eq!(model.max_retries, 0);

    let bot = &settings.plugins["bot"];
    assert_eq!(bot.token.expose(), "0123456789abcdef");
    assert!(bot.can_trigger);
    assert!(bot.can_subscribe);
    assert_eq!(
        bot.hooks,
        BTreeSet::from([HookPoint::RunBefore, HookPoint::ToolBefore])
    );
    assert_eq!(bot.agents, BTreeSet::from(["assistant".to_owned()]));
    assert_eq!(bot.observe, BTreeSet::from(["assistant".to_owned()]));
    assert_eq!(
        bot.context,
        BTreeSet::from([ContextKey("approval.user_id".to_owned())])
    );
    let approval = &settings.plugins["approval"];
    assert!(!approval.can_trigger);
    assert!(approval.can_subscribe);
    assert_eq!(approval.hooks, BTreeSet::from([HookPoint::ToolBefore]));

    let demo = &settings.tools["demo"];
    assert_eq!(demo.url, "http://127.0.0.1:8000/mcp");
    assert_eq!(demo.token.as_ref().unwrap().expose(), "tool-secret");
    assert_eq!(demo.timeout, Duration::from_secs(45));

    let agent = &settings.agents["assistant"];
    assert_eq!(agent.model, "main");
    assert_eq!(agent.prompt, "You are concise.\n");
    assert_eq!(agent.max_turns, 7);
    assert_eq!(agent.history_runs, 0);
    assert_eq!(agent.max_tool_result_bytes, 4096);

    let lookup = &agent.tools[&tool("demo.lookup")];
    assert_eq!(lookup.replay, Replay::Safe);
    assert_eq!(lookup.timeout, Some(Duration::from_secs(10)));
    assert!(lookup.bind.is_empty());
    let deploy = &agent.tools[&tool("demo.deploy")];
    assert_eq!(deploy.replay, Replay::Unsafe);
    assert_eq!(deploy.timeout, None);
    assert_eq!(
        deploy.bind["user"],
        Bind::Context(ContextKey("bot.user_id".to_owned()))
    );
    assert_eq!(deploy.bind["session"], Bind::SessionId);
    assert_eq!(deploy.bind["run"], Bind::RunId);
    assert_eq!(
        deploy.bind["region"],
        Bind::Value(ContextValue::Text("tw".to_owned()))
    );
    assert_eq!(deploy.bind["attempts"], Bind::Value(ContextValue::Int(3)));
    assert_eq!(
        deploy.bind["enabled"],
        Bind::Value(ContextValue::Bool(true))
    );
    assert_eq!(deploy.bind["workspace"], Bind::Omit);

    assert_eq!(agent.hooks.len(), 2);
    let before = &agent.hooks[0];
    assert_eq!(before.plugin, "bot");
    assert_eq!(before.point, HookPoint::RunBefore);
    assert_eq!(before.mode, HookMode::Mutate);
    assert_eq!(before.timeout, Duration::from_secs(2));
    assert_eq!(before.on_failure, OnFailure::Continue);
    assert_eq!(before.max_added_bytes, 1024);
    assert!(before.match_tools.is_none());
    let gate = &agent.hooks[1];
    assert_eq!(gate.plugin, "approval");
    assert_eq!(gate.point, HookPoint::ToolBefore);
    assert_eq!(gate.mode, HookMode::Gate);
    assert_eq!(gate.timeout, Duration::from_secs(9));
    assert_eq!(gate.on_failure, OnFailure::Block);
    assert_eq!(gate.max_added_bytes, 2048);
    assert_eq!(
        gate.match_tools.as_ref().unwrap(),
        &BTreeSet::from([tool("demo.deploy")])
    );

    assert_eq!(settings.limits.llm_concurrency, 6);
    assert_eq!(
        settings.limits.llm_reserve,
        BTreeMap::from([("assistant".to_owned(), 2)])
    );
    assert_eq!(settings.limits.queue_max, 50);
    assert_eq!(
        settings.limits.per_context,
        vec![weftline::settings::PerContextLimit {
            key: ContextKey("approval.user_id".to_owned()),
            running: 2,
            queued: 10,
        }]
    );
    assert_eq!(
        settings.limits.tool_concurrency,
        BTreeMap::from([("demo".to_owned(), 3)])
    );
}

#[test]
fn duration_units_are_parsed() {
    let settings = parse_text(
        r#"
server:
  cancel_grace: 500ms
  max_suspend: 2m
models:
  main:
    base_url: https://example.com/v1
    model: m
    idle_timeout: 1h
    total_timeout: 15m
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
    timeout: 60s
"#,
    )
    .unwrap();
    assert_eq!(settings.server.cancel_grace, Duration::from_millis(500));
    assert_eq!(settings.server.max_suspend, Duration::from_secs(120));
    assert_eq!(
        settings.models["main"].idle_timeout,
        Duration::from_secs(3600)
    );
    assert_eq!(
        settings.models["main"].total_timeout,
        Duration::from_secs(900)
    );
    assert_eq!(settings.tools["demo"].timeout, Duration::from_secs(60));
}

#[test]
fn zero_duration_is_invalid() {
    for unit in ["ms", "s", "m", "h"] {
        let text = format!("server:\n  cancel_grace: 0{unit}\n");
        let text = err_text(&text);
        assert!(text.contains("server.cancel_grace"), "{text}");
        assert!(text.contains("greater than zero"), "{text}");
    }
}

#[test]
fn malformed_durations_are_invalid() {
    for value in ["5", "-5s", "1.5s", "1d", "5S", "s", "5 s"] {
        let text = format!("server:\n  max_suspend: \"{value}\"\n");
        let text = err_text(&text);
        assert!(text.contains("server.max_suspend"), "{text}");
        assert!(text.contains("must be a duration"), "{text}");
    }
}

#[test]
fn token_with_yaml_specials_survives() {
    let text = r#"
plugins:
  bot:
    token: |
      abcdefgh: # " \
      ijklmnop
"#;
    let settings = parse_text(text).unwrap();
    assert_eq!(
        settings.plugins["bot"].token.expose(),
        "abcdefgh: # \" \\\nijklmnop\n"
    );

    let token = "abcdefgh: # \" \\\nijklmnop";
    let settings = parse_in(
        Path::new("."),
        "plugins:\n  bot:\n    token: ${TOKEN}\n",
        &[("TOKEN", token)],
    )
    .unwrap();
    assert_eq!(settings.plugins["bot"].token.expose(), token);
}

#[test]
fn environment_expansion_cannot_change_yaml_structure() {
    let token = "abc: def\ninjected: true\n# \" \\";
    let settings = parse_in(
        Path::new("."),
        "plugins:\n  bot:\n    token: ${TOKEN}\n",
        &[("TOKEN", token)],
    )
    .unwrap();
    assert_eq!(settings.plugins["bot"].token.expose(), token);
    assert_eq!(settings.plugins.len(), 1);
    assert!(!settings.plugins.contains_key("injected"));
}

#[test]
fn environment_escape_defaults_and_empty_values() {
    let settings = parse_in(
        Path::new("."),
        r#"
server:
  listen: "$${HOST}$PORT:8788"
  database: ${DB:-weftline.sqlite}
  max_suspend: ${EMPTY:-24h}
"#,
        &[("PORT", "8788"), ("EMPTY", "")],
    )
    .unwrap();
    assert_eq!(settings.server.listen, "${HOST}$PORT:8788");
    assert_eq!(settings.server.database, PathBuf::from("weftline.sqlite"));
    assert_eq!(settings.server.max_suspend, Duration::from_secs(86_400));

    let settings = parse_in(
        Path::new("."),
        "server:\n  database: ${DB:-fallback.sqlite}\n",
        &[("DB", "custom.sqlite")],
    )
    .unwrap();
    assert_eq!(settings.server.database, PathBuf::from("custom.sqlite"));
}

#[test]
fn missing_environment_variable_names_variable_and_path() {
    let error = parse_in(
        Path::new("."),
        "plugins:\n  discord:\n    token: ${DISCORD_TOKEN}\n",
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("plugins.discord.token"), "{text}");
    assert!(text.contains("DISCORD_TOKEN"), "{text}");
}

#[test]
fn plugin_allow_lists_permissions() {
    let settings = parse_text(
        r#"
plugins:
  bot:
    token: 0123456789abcdef
    allow: [trigger, subscribe, "hook:run.before", "hook:tool.before"]
"#,
    )
    .unwrap();
    let bot = &settings.plugins["bot"];
    assert!(bot.can_trigger);
    assert!(bot.can_subscribe);
    assert_eq!(
        bot.hooks,
        BTreeSet::from([HookPoint::RunBefore, HookPoint::ToolBefore])
    );

    let text = err_text(
        r#"
plugins:
  bot:
    token: 0123456789abcdef
    allow: [bogus]
"#,
    );
    assert!(text.contains("plugins.bot.allow.0"), "{text}");
    assert!(text.contains("must be one of"), "{text}");
}

#[test]
fn model_before_mutate_accepted_and_gate_match_and_missing_permission_rejected() {
    let dir = dir_with_prompt();
    let settings = parse_in(
        dir.path(),
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
plugins:
  compactor:
    token: 0123456789abcdef
    allow: ["hook:model.before"]
agents:
  assistant:
    model: main
    prompt: prompt.md
    hooks:
      - plugin: compactor
        point: model.before
        mode: mutate
        timeout: 2s
"#,
        &[],
    )
    .unwrap();
    assert!(
        settings.plugins["compactor"]
            .hooks
            .contains(&HookPoint::ModelBefore)
    );
    assert_eq!(settings.agents["assistant"].hooks.len(), 1);
    assert_eq!(
        settings.agents["assistant"].hooks[0].point,
        HookPoint::ModelBefore
    );
    assert_eq!(settings.agents["assistant"].hooks[0].mode, HookMode::Mutate);

    // `mode: gate` for `model.before` stays rejected as reserved.
    let text = err_text(
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
plugins:
  bot:
    token: 0123456789abcdef
    allow: ["hook:model.before"]
agents:
  assistant:
    model: main
    prompt: prompt.md
    hooks:
      - plugin: bot
        point: model.before
        mode: gate
"#,
    );
    assert!(text.contains("agents.assistant.hooks.0.mode"), "{text}");
    assert!(text.contains("reserved"), "{text}");

    // `match` is not allowed on `model.before`.
    let text = err_text(
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
plugins:
  bot:
    token: 0123456789abcdef
    allow: ["hook:model.before"]
agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.ping: {}
    hooks:
      - plugin: bot
        point: model.before
        mode: mutate
        match: [demo.ping]
"#,
    );
    assert!(text.contains("agents.assistant.hooks.0.match"), "{text}");

    // Missing `hook:model.before` permission is rejected.
    let text = err_text(
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
plugins:
  bot:
    token: 0123456789abcdef
    allow: ["hook:run.before"]
agents:
  assistant:
    model: main
    prompt: prompt.md
    hooks:
      - plugin: bot
        point: model.before
        mode: mutate
"#,
    );
    assert!(text.contains("agents.assistant.hooks.0.plugin"), "{text}");
    assert!(text.contains("permission"), "{text}");
}

#[test]
fn bind_accepts_all_forms() {
    let dir = dir_with_prompt();
    let settings = parse_in(
        dir.path(),
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
plugins:
  discord:
    token: 0123456789abcdef
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.call:
        bind:
          user_id: discord.user_id
          session: core.session_id
          run: core.run_id
          region:
            value: tw
          attempts:
            value: 3
          enabled:
            value: true
          workspace:
            omit: true
          flow_value: { value: 7 }
          flow_omit: { omit: true }
"#,
        &[],
    )
    .unwrap();
    let bind = &settings.agents["assistant"].tools[&tool("demo.call")].bind;
    assert_eq!(
        bind["user_id"],
        Bind::Context(ContextKey("discord.user_id".to_owned()))
    );
    assert_eq!(bind["session"], Bind::SessionId);
    assert_eq!(bind["run"], Bind::RunId);
    assert_eq!(
        bind["region"],
        Bind::Value(ContextValue::Text("tw".to_owned()))
    );
    assert_eq!(bind["attempts"], Bind::Value(ContextValue::Int(3)));
    assert_eq!(bind["enabled"], Bind::Value(ContextValue::Bool(true)));
    assert_eq!(bind["workspace"], Bind::Omit);
    assert_eq!(bind["flow_value"], Bind::Value(ContextValue::Int(7)));
    assert_eq!(bind["flow_omit"], Bind::Omit);
}

#[test]
fn bind_rejects_invalid_forms() {
    let cases = [
        ("core.other", "core"),
        ("7", "must be a context key"),
        ("[1]", "must be a context key"),
        ("{ value: [1] }", "`value` must be"),
        ("{ omit: false }", "`omit` must be `true`"),
        ("{ other: 1 }", "must be a context key"),
        ("null", "must be a context key"),
        ("{ value: 1, extra: 2 }", "must be a context key"),
    ];
    for (binding, expected) in cases {
        let dir = dir_with_prompt();
        let text = bind_config(binding);
        let error = parse_in(dir.path(), &text, &[]).unwrap_err();
        let text = error.to_string();
        assert!(
            text.contains("agents.assistant.tools.demo.call.bind.session"),
            "{binding}: {text}"
        );
        assert!(text.contains(expected), "{binding}: {text}");
    }
}

#[test]
fn hooks_get_mode_and_timeout_defaults() {
    let dir = dir_with_prompt();
    let settings = parse_in(
        dir.path(),
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
plugins:
  approval:
    token: 0123456789abcdef
    allow: [subscribe, "hook:run.before", "hook:tool.before"]
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.deploy: {}
    hooks:
      - plugin: approval
        point: run.before
        mode: mutate
      - plugin: approval
        point: tool.before
        mode: gate
        match: [demo.deploy]
"#,
        &[],
    )
    .unwrap();
    let hooks = &settings.agents["assistant"].hooks;
    for hook in hooks {
        assert_eq!(hook.timeout, Duration::from_secs(5));
        assert_eq!(hook.max_added_bytes, 32 * 1024);
    }
    assert_eq!(hooks[0].on_failure, OnFailure::Continue);
    assert_eq!(hooks[1].on_failure, OnFailure::Block);
    assert_eq!(
        hooks[1].match_tools.as_ref().unwrap(),
        &BTreeSet::from([tool("demo.deploy")])
    );
}

#[test]
fn hook_plugin_needs_the_matching_permission() {
    let dir = dir_with_prompt();
    let error = parse_in(
        dir.path(),
        r#"
plugins:
  approval:
    token: 0123456789abcdef
    allow: [subscribe]
agents:
  assistant:
    model: main
    prompt: prompt.md
    hooks:
      - plugin: approval
        point: run.before
        mode: mutate
"#,
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("agents.assistant.hooks.0.plugin"), "{text}");
    assert!(text.contains("permission"), "{text}");
}

#[test]
fn duplicate_plugin_point_and_mode_is_rejected() {
    let dir = dir_with_prompt();
    let error = parse_in(
        dir.path(),
        r#"
plugins:
  approval:
    token: 0123456789abcdef
    allow: ["hook:tool.before"]
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.lookup: {}
      demo.deploy: {}
    hooks:
      - plugin: approval
        point: tool.before
        mode: gate
        match: [demo.lookup]
      - plugin: approval
        point: tool.before
        mode: gate
        match: [demo.deploy]
"#,
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("agents.assistant.hooks.1"), "{text}");
    assert!(
        text.contains("repeats the same plugin, point and mode"),
        "{text}"
    );
}

#[test]
fn match_is_only_allowed_on_tool_before() {
    let dir = dir_with_prompt();
    let error = parse_in(
        dir.path(),
        r#"
plugins:
  approval:
    token: 0123456789abcdef
    allow: ["hook:run.before"]
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.lookup: {}
    hooks:
      - plugin: approval
        point: run.before
        mode: mutate
        match: [demo.lookup]
"#,
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("agents.assistant.hooks.0.match"), "{text}");
    assert!(text.contains("only allowed for `tool.before`"), "{text}");
}

#[test]
fn names_must_match_the_allowed_pattern() {
    let cases = [
        (
            "models:\n  Main:\n    base_url: https://example.com/v1\n    model: m\n",
            "models.Main",
        ),
        (
            "plugins:\n  Bad:\n    token: 0123456789abcdef\n",
            "plugins.Bad",
        ),
        (
            "tools:\n  Demo:\n    url: http://127.0.0.1:8000/mcp\n",
            "tools.Demo",
        ),
    ];
    for (text, path) in cases {
        let error = err_text(text);
        assert!(error.contains(path), "{path}: {error}");
        assert!(error.contains("`[a-z0-9_-]+`"), "{path}: {error}");
    }

    let dir = dir_with_prompt();
    let error = parse_in(
        dir.path(),
        r#"
agents:
  Assistant:
    model: main
    prompt: prompt.md
"#,
        &[],
    )
    .unwrap_err();
    assert!(error.to_string().contains("agents.Assistant"), "{error}");

    let error = err_text("plugins:\n  core:\n    token: 0123456789abcdef\n");
    let text = error.to_string();
    assert!(text.contains("plugins.core"), "{text}");
    assert!(text.contains("reserved"), "{text}");
}

#[test]
fn every_reference_must_exist() {
    let dir = dir_with_prompt();
    let error = parse_in(
        dir.path(),
        r#"
plugins:
  bot:
    token: 0123456789abcdef
    agents: [ghost]
    observe: [ghost]
    context: [ghost.field]
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
agents:
  assistant:
    model: missing-model
    prompt: prompt.md
    tools:
      missing.call: {}
      demo.lookup:
        bind:
          session: ghost.field
    hooks:
      - plugin: ghost
        point: tool.before
        mode: gate
        match: [demo.missing]
limits:
  llm:
    reserve:
      ghost: 1
  per_context:
    - key: ghost.field
      running: 1
      queued: 1
  tools:
    ghost:
      concurrency: 1
"#,
        &[],
    )
    .unwrap_err();
    assert!(error.problems().len() >= 11, "{error}");
    let text = error.to_string();
    for path in [
        "agents.assistant.model",
        "agents.assistant.tools.missing.call",
        "agents.assistant.tools.demo.lookup.bind.session",
        "agents.assistant.hooks.0.plugin",
        "agents.assistant.hooks.0.match.0",
        "plugins.bot.agents.0",
        "plugins.bot.observe.0",
        "plugins.bot.context.0",
        "limits.llm.reserve.ghost",
        "limits.per_context.0.key",
        "limits.tools.ghost",
    ] {
        assert!(text.contains(path), "{path}: {text}");
    }
}

#[test]
fn plugin_tokens_need_length_and_uniqueness() {
    let error = parse_text(
        r#"
plugins:
  short:
    token: tiny-secret-1
  first:
    token: 0123456789abcdef
  second:
    token: 0123456789abcdef
"#,
    )
    .unwrap_err();
    let display = error.to_string();
    assert!(display.contains("plugins.short.token"), "{display}");
    assert!(display.contains("at least 16 characters"), "{display}");
    assert!(display.contains("plugins.second.token"), "{display}");
    assert!(display.contains("must differ"), "{display}");
    assert!(!display.contains("tiny-secret-1"), "{display}");
    assert!(!display.contains("0123456789abcdef"), "{display}");
    let debug = format!("{error:?}");
    assert!(!debug.contains("tiny-secret-1"), "{debug}");
    assert!(!debug.contains("0123456789abcdef"), "{debug}");
}

#[test]
fn reserved_slots_fit_inside_concurrency() {
    let dir = dir_with_prompt();
    let error = parse_in(
        dir.path(),
        &two_agent_config("      alpha: 2\n      beta: 2\n", 3),
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("limits.llm.reserve"), "{text}");
    assert!(text.contains("must not exceed"), "{text}");

    let error = parse_in(dir.path(), &two_agent_config("      alpha: 2\n", 2), &[]).unwrap_err();
    let text = error.to_string();
    assert!(text.contains("limits.llm.reserve"), "{text}");
    assert!(text.contains("leaves no slot"), "{text}");

    parse_in(
        dir.path(),
        &two_agent_config("      alpha: 1\n      beta: 1\n", 2),
        &[],
    )
    .unwrap();
    parse_in(dir.path(), &two_agent_config("      alpha: 1\n", 3), &[]).unwrap();
}

#[test]
fn counts_are_at_least_one() {
    let error = err_text(
        r#"
server:
  max_message_bytes: 0
models:
  main:
    base_url: https://example.com/v1
    model: m
    max_retries: -1
"#,
    );
    for path in ["server.max_message_bytes", "models.main.max_retries"] {
        assert!(error.contains(path), "{path}: {error}");
    }
    assert!(error.contains("at least 1"), "{error}");

    let negative = err_text("limits:\n  queue:\n    max: -1\n");
    assert!(negative.contains("limits.queue.max"), "{negative}");
    assert!(negative.contains("at least 1"), "{negative}");

    let dir = dir_with_prompt();
    let error = parse_in(
        dir.path(),
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
plugins:
  bot:
    token: 0123456789abcdef
    allow: ["hook:run.before"]
agents:
  assistant:
    model: main
    prompt: prompt.md
    max_turns: 0
    history_runs: -1
    max_tool_result_bytes: 0
    hooks:
      - plugin: bot
        point: run.before
        mode: mutate
        max_added_bytes: 0
"#,
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    for path in [
        "agents.assistant.max_turns",
        "agents.assistant.history_runs",
        "agents.assistant.max_tool_result_bytes",
        "agents.assistant.hooks.0.max_added_bytes",
    ] {
        assert!(text.contains(path), "{path}: {text}");
    }

    let error = parse_in(
        dir.path(),
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
plugins:
  bot:
    token: 0123456789abcdef
tools:
  demo:
    url: http://127.0.0.1:8000/mcp
agents:
  assistant:
    model: main
    prompt: prompt.md
limits:
  llm:
    concurrency: 0
    reserve:
      assistant: 0
  queue:
    max: 0
  per_context:
    - key: bot.user_id
      running: 0
      queued: 0
  tools:
    demo:
      concurrency: 0
"#,
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    for path in [
        "limits.llm.concurrency",
        "limits.llm.reserve.assistant",
        "limits.queue.max",
        "limits.per_context.0.running",
        "limits.per_context.0.queued",
        "limits.tools.demo.concurrency",
    ] {
        assert!(text.contains(path), "{path}: {text}");
    }
}

#[test]
fn urls_must_be_http_or_https() {
    let error = err_text(
        r#"
models:
  main:
    base_url: ftp://example.com/v1
    model: m
tools:
  demo:
    url: example.com/mcp
"#,
    );
    assert!(error.contains("models.main.base_url"), "{error}");
    assert!(error.contains("tools.demo.url"), "{error}");
    assert!(error.contains("must be an http or https URL"), "{error}");

    parse_text(
        r#"
models:
  main:
    base_url: HTTPS://EXAMPLE.COM/v1
    model: m
"#,
    )
    .unwrap();
}

#[test]
fn prompt_and_database_are_relative_to_the_config() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("prompts")).unwrap();
    std::fs::write(dir.path().join("prompts/assistant.md"), "relative prompt\n").unwrap();
    let settings = parse_in(
        dir.path(),
        r#"
server:
  database: data/weftline.sqlite
models:
  main:
    base_url: https://example.com/v1
    model: m
agents:
  assistant:
    model: main
    prompt: prompts/assistant.md
"#,
        &[],
    )
    .unwrap();
    assert_eq!(
        settings.server.database,
        dir.path().join("data/weftline.sqlite")
    );
    assert_eq!(settings.agents["assistant"].prompt, "relative prompt\n");

    let error = parse_in(
        dir.path(),
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
agents:
  assistant:
    model: main
    prompt: missing.md
"#,
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("agents.assistant.prompt"), "{text}");
    assert!(text.contains("cannot read prompt file"), "{text}");
}

#[test]
fn load_reads_the_file_and_resolves_next_to_it() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("prompt.md"), "loaded prompt\n").unwrap();
    let config = dir.path().join("weftline.yaml");
    std::fs::write(
        &config,
        r#"
models:
  main:
    base_url: https://example.com/v1
    model: m
agents:
  assistant:
    model: main
    prompt: prompt.md
"#,
    )
    .unwrap();
    let settings = load(&config).unwrap();
    assert_eq!(settings.server.database, dir.path().join("weftline.sqlite"));
    assert_eq!(settings.agents["assistant"].prompt, "loaded prompt\n");

    let error = load(&dir.path().join("missing.yaml")).unwrap_err();
    assert!(error.to_string().contains("cannot read"), "{error}");
}

#[test]
fn unknown_fields_are_rejected_everywhere() {
    let top = parse_text("extra: 1").unwrap_err().to_string();
    assert!(top.contains("unknown field"), "{top}");
    assert!(top.contains("extra"), "{top}");

    let cases = [
        "extra: 1",
        "server:\n  extra: 1",
        "models:\n  main:\n    base_url: https://example.com/v1\n    model: m\n    extra: 1",
        "plugins:\n  bot:\n    token: 0123456789abcdef\n    extra: 1",
        "tools:\n  demo:\n    url: http://127.0.0.1:8000/mcp\n    extra: 1",
        "agents:\n  assistant:\n    model: main\n    prompt: prompt.md\n    extra: 1",
        "agents:\n  assistant:\n    model: main\n    prompt: prompt.md\n    tools:\n      demo.call:\n        extra: 1",
        "agents:\n  assistant:\n    model: main\n    prompt: prompt.md\n    hooks:\n      - plugin: bot\n        point: run.before\n        mode: mutate\n        extra: 1",
        "limits:\n  extra: 1",
        "limits:\n  llm:\n    extra: 1",
        "limits:\n  queue:\n    extra: 1",
        "limits:\n  per_context:\n    - key: bot.user_id\n      running: 1\n      queued: 1\n      extra: 1",
        "limits:\n  tools:\n    demo:\n      concurrency: 1\n      extra: 1",
    ];
    for case in cases {
        let error = parse_text(case).unwrap_err();
        assert!(
            error.to_string().contains("unknown field"),
            "{case}: {error}"
        );
    }
}

#[test]
fn missing_required_fields_name_their_paths() {
    let dir = dir_with_prompt();
    let error = parse_in(
        dir.path(),
        r#"
models:
  main:
    base_url: https://example.com/v1
plugins:
  bot: {}
tools:
  demo: {}
agents:
  assistant:
    prompt: prompt.md
limits:
  per_context:
    - key: bot.user_id
  tools:
    demo: {}
"#,
        &[],
    )
    .unwrap_err();
    let text = error.to_string();
    for path in [
        "models.main.model",
        "plugins.bot.token",
        "tools.demo.url",
        "agents.assistant.model",
        "limits.per_context.0.running",
        "limits.per_context.0.queued",
        "limits.tools.demo.concurrency",
    ] {
        assert!(text.contains(path), "{path}: {text}");
    }
}

#[test]
fn errors_never_contain_secrets_or_expanded_values() {
    let error = parse_in(
        Path::new("."),
        r#"
server:
  max_suspend: "${SECRET_DURATION}"
models:
  main:
    base_url: "${SECRET_URL}"
    api_key: "${SECRET_API_KEY}"
    model: m
plugins:
  first:
    token: "${SECRET_TOKEN}"
    agents: ["${SECRET_AGENT}"]
  second:
    token: "${SECRET_TOKEN}"
  third:
    token: "${SHORT_TOKEN}"
"#,
        &[
            ("SECRET_DURATION", "super-secret-duration"),
            ("SECRET_URL", "ftp://super-secret-host.example"),
            ("SECRET_API_KEY", "sk-super-secret-api-key"),
            ("SECRET_TOKEN", "super-secret-token-0123456789"),
            ("SECRET_AGENT", "super-secret-agent"),
            ("SHORT_TOKEN", "tiny-secret"),
        ],
    )
    .unwrap_err();
    let display = error.to_string();
    let debug = format!("{error:?}");
    for secret in [
        "super-secret-duration",
        "super-secret-host",
        "sk-super-secret-api-key",
        "super-secret-token",
        "super-secret-agent",
        "tiny-secret",
    ] {
        assert!(!display.contains(secret), "{secret}: {display}");
        assert!(!debug.contains(secret), "{secret}: {debug}");
    }
    assert!(display.contains("plugins.first.agents.0"), "{display}");
    assert!(display.contains("plugins.second.token"), "{display}");
    assert!(display.contains("plugins.third.token"), "{display}");
    assert!(display.contains("server.max_suspend"), "{display}");
    assert!(display.contains("models.main.base_url"), "{display}");
}

#[test]
fn structural_errors_do_not_echo_values() {
    let numeric = "1234567890123456";
    let error = parse_text(&format!("plugins:\n  bot:\n    token: {numeric}\n")).unwrap_err();
    let display = error.to_string();
    assert!(display.contains("invalid configuration"), "{display}");
    assert!(!display.contains(numeric), "{display}");

    let error = parse_in(
        Path::new("."),
        "limits:\n  queue:\n    max: ${SECRET_COUNT}\n",
        &[("SECRET_COUNT", "super-secret-count")],
    )
    .unwrap_err();
    let display = error.to_string();
    let debug = format!("{error:?}");
    assert!(!display.contains("super-secret-count"), "{display}");
    assert!(!debug.contains("super-secret-count"), "{debug}");
}

#[test]
fn shipped_example_loads() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let path = manifest.join("../../examples/config/weftline.yaml");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let base_dir = path.parent().unwrap();
    let settings = parse_in(
        base_dir,
        &text,
        &[
            ("LLM_BASE_URL", "https://api.example.com/v1"),
            ("LLM_API_KEY", "sk-example-key"),
            ("LLM_DEFAULT_MODEL", "example-model"),
            ("CLI_PLUGIN_TOKEN", "cli-token-0123456789"),
            ("APPROVAL_PLUGIN_TOKEN", "approval-token-0123456789"),
            ("CONTEXT_PLUGIN_TOKEN", "context-token-0123456789"),
        ],
    )
    .unwrap();

    assert_eq!(
        settings.models["main"].base_url,
        "https://api.example.com/v1"
    );
    assert_eq!(settings.models["main"].model, "example-model");
    assert!(settings.plugins.contains_key("cli"));
    assert!(settings.plugins.contains_key("approval"));
    assert!(settings.plugins["cli"].can_trigger);
    assert!(settings.plugins["cli"].can_subscribe);
    assert!(
        settings.plugins["approval"]
            .hooks
            .contains(&HookPoint::ToolBefore)
    );
    assert_eq!(settings.tools["demo"].url, "http://127.0.0.1:8000/mcp");
    assert_eq!(
        settings.tools["workspace-slim"].url,
        "http://127.0.0.1:8003/mcp"
    );
    assert_eq!(
        settings.plugins["cli"].agents,
        BTreeSet::from(["assistant".to_owned(), "assistant-slim".to_owned()])
    );
    assert_eq!(settings.limits.tool_concurrency["workspace-slim"], 4);

    let agent = &settings.agents["assistant"];
    assert_eq!(agent.tools[&tool("demo.lookup")].replay, Replay::Safe);
    assert_eq!(agent.tools[&tool("demo.deploy")].replay, Replay::Unsafe);
    assert_eq!(agent.tools[&tool("skills.view")].replay, Replay::Safe);
    assert_eq!(agent.hooks.len(), 2);
    assert_eq!(agent.hooks[0].plugin, "context");
    assert_eq!(agent.hooks[0].point, HookPoint::RunBefore);
    assert_eq!(agent.hooks[0].mode, HookMode::Mutate);
    assert_eq!(agent.hooks[1].plugin, "approval");
    assert_eq!(agent.hooks[1].point, HookPoint::ToolBefore);
    assert_eq!(agent.hooks[1].mode, HookMode::Gate);
    assert_eq!(
        agent.hooks[1].match_tools.as_ref().unwrap(),
        &BTreeSet::from([tool("demo.deploy")])
    );
    assert!(!agent.prompt.is_empty());
    assert!(!agent.tools.contains_key(&tool("workspace-slim.run")));

    let slim = &settings.agents["assistant-slim"];
    assert!(slim.prompt.contains("workspace-slim__run"));
    assert_eq!(slim.tools[&tool("demo.lookup")].replay, Replay::Safe);
    assert_eq!(slim.tools[&tool("demo.deploy")].replay, Replay::Unsafe);
    assert_eq!(
        slim.tools[&tool("workspace-slim.run")].replay,
        Replay::Unsafe
    );
    assert_eq!(
        slim.tools[&tool("workspace-slim.run")].timeout,
        Some(Duration::from_secs(330))
    );
    assert_eq!(
        slim.tools[&tool("workspace-slim.run")].bind["session_id"],
        Bind::SessionId
    );
    assert_eq!(
        slim.tools[&tool("workspace-slim.view")].timeout,
        Some(Duration::from_secs(120))
    );
    assert_eq!(
        slim.tools[&tool("workspace-slim.import")].timeout,
        Some(Duration::from_secs(180))
    );
    assert_eq!(
        slim.tools[&tool("workspace-slim.export")].timeout,
        Some(Duration::from_secs(180))
    );
    assert_eq!(slim.tools[&tool("skills.view")].replay, Replay::Safe);
    assert_eq!(slim.hooks.len(), 2);
    assert_eq!(slim.hooks[0].plugin, "context");
    assert_eq!(slim.hooks[0].point, HookPoint::RunBefore);
    assert_eq!(slim.hooks[0].mode, HookMode::Mutate);
    assert_eq!(slim.hooks[1].plugin, "approval");
    assert_eq!(slim.hooks[1].point, HookPoint::ToolBefore);
    assert_eq!(slim.hooks[1].mode, HookMode::Gate);
    assert_eq!(
        slim.hooks[1].match_tools.as_ref().unwrap(),
        &BTreeSet::from([tool("demo.deploy")])
    );
    assert!(!slim.tools.contains_key(&tool("workspace.run")));
}

#[test]
fn listen_must_have_a_host_and_a_port() {
    for listen in ["localhost:8787", "[::1]:0", "0.0.0.0:9000"] {
        parse_text(&format!("server: {{ listen: \"{listen}\" }}")).unwrap();
    }
    for listen in [
        "8787",
        "localhost",
        ":8787",
        "localhost:http",
        "localhost:70000",
    ] {
        let error = err_text(&format!("server: {{ listen: \"{listen}\" }}"));
        assert!(error.contains("server.listen"), "{listen}: {error}");
    }
}
