mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use tempfile::TempDir;
use testkit::{ChatRequest, FakeLlm, FakeMcp, Gate, Reply};
use tokio::time::timeout;

use common::{CoreHarness, DEFAULT_TIMEOUT, PluginClient, run_cli};

fn basic_config(llm_base_url: &str) -> String {
    format!(
        r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite

models:
  main:
    base_url: "{llm_base_url}"
    model: "fake-model"

plugins:
  cli:
    token: "tok-cli-0123456789abcdef"
    allow: [trigger, subscribe]
    agents: [assistant]

agents:
  assistant:
    model: main
    prompt: prompt.md
"#
    )
}

#[tokio::test]
async fn text_reply_streams_deltas_then_message_completed_then_run_completed_with_metadata() {
    let llm = FakeLlm::start(Arc::new(|_req: &ChatRequest| {
        Reply::text("Hello from Weftline!")
    }))
    .await;

    let mut core = CoreHarness::new(
        &basic_config(llm.base_url()),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), "tok-cli-0123456789abcdef").await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "replies",
        json!({ "origin": "self", "types": ["run.*", "message.*"] }),
    )
    .await;

    let metadata = json!({ "reply_to": "msg-42", "channel": "general" });
    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s1",
            "request_id": "req-text-1",
            "input": [{ "type": "text", "text": "Say hello" }],
            "metadata": metadata,
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    let mut deltas = String::new();
    let mut delta_count = 0usize;
    let mut saw_message_completed = false;
    let mut saw_run_completed = false;

    while !saw_run_completed {
        let ev = cli.next_event(DEFAULT_TIMEOUT).await;
        assert_eq!(ev["run_id"].as_str(), Some(run_id.as_str()));

        match ev["type"].as_str().expect("event type") {
            "message.delta" => {
                assert!(
                    !saw_message_completed,
                    "delta must arrive before message.completed"
                );
                delta_count += 1;
                deltas.push_str(ev["data"]["text"].as_str().expect("delta text"));
            }
            "message.completed" => {
                assert_eq!(ev["metadata"], metadata);
                assert!(delta_count > 0, "expected at least one delta");
                assert_eq!(ev["data"]["text"].as_str(), Some("Hello from Weftline!"));
                saw_message_completed = true;
            }
            "run.completed" => {
                assert_eq!(ev["metadata"], metadata);
                assert!(
                    saw_message_completed,
                    "message.completed must arrive before run.completed"
                );
                assert_eq!(ev["data"]["text"].as_str(), Some("Hello from Weftline!"));
                saw_run_completed = true;
            }
            _ => {
                assert_eq!(ev["metadata"], metadata);
            }
        }
    }

    assert_eq!(deltas, "Hello from Weftline!");
    cli.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

/// The log lines of one run, in order, without timestamps.
fn run_log(stderr: &str, run_id: &str) -> Vec<String> {
    stderr
        .lines()
        .filter(|line| line.contains(run_id))
        .filter_map(|line| line.split_once(' ').map(|(_, rest)| rest.trim().to_owned()))
        .collect()
}

#[tokio::test]
async fn log_tells_the_story_of_a_run_without_its_content() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "deploy",
        json!({ "type": "object", "properties": { "service": { "type": "string" } } }),
    )
    .handler(|_| async move { Ok("content-result".to_owned()) })
    .register();
    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        match req.tool_results().len() {
            0 => Reply::tool("demo__deploy", json!({ "service": "content-argument" })),
            1 => Reply::tool("made_up", json!({ "service": "content-argument" })),
            _ => Reply::text("content-answer"),
        }
    }))
    .await;
    let config = format!(
        "{}    tools:\n      demo.deploy: {{ replay: unsafe }}\ntools:\n  demo: {{ url: \"{}\" }}\n",
        basic_config(llm.base_url()),
        mcp.url()
    );
    let mut core = CoreHarness::new(&config, &[("prompt.md", "content-prompt")]);
    core.start().await;
    let mut cli = PluginClient::connect(&core.ws_url(), "tok-cli-0123456789abcdef").await;
    cli.initialize(&[]).await;
    cli.subscribe("s", json!({ "types": ["run.*"] })).await;
    let started = cli
        .start_run(json!({
            "agent": "assistant", "session": "s1", "request_id": "r1",
            "input": [{ "type": "text", "text": "content-input" }],
            "context": { "user": "content-context" },
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| ev["type"] == "run.completed")
        .await;
    cli.close();
    core.sigterm_and_wait(DEFAULT_TIMEOUT).await;

    let stderr = core.stderr();
    let log = run_log(&stderr, &run_id);
    let mut lines = log.iter();
    for expected in [
        "run accepted",
        "run started",
        "model replied",
        "calling tool",
        "tool finished",
        "model replied",
        "tool not run",
        "model replied",
        "run completed",
    ] {
        assert!(
            lines.any(|line| line.contains(expected)),
            "no `{expected}` in its place:\n{stderr}"
        );
    }
    assert!(stderr.contains("plugin connected") && stderr.contains("plugin disconnected"));
    assert!(
        !stderr.contains("content-"),
        "content in the log:\n{stderr}"
    );
    assert!(!stderr.contains("tok-cli"), "token in the log:\n{stderr}");
}

#[tokio::test]
async fn tool_call_hides_bind_fills_values_sets_meta_and_delivers_result_to_model() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "deploy",
        json!({
            "type": "object",
            "properties": {
                "service": { "type": "string" },
                "user_id": { "type": "string" },
                "region": { "type": "string" },
                "secret_internal": { "type": "string" }
            },
            "required": ["service", "user_id", "region"]
        }),
    )
    .description("Deploy a service")
    .handler(|args| async move {
        let service = args
            .get("service")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        let user_id = args
            .get("user_id")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        let region = args
            .get("region")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        Ok(format!("deployed {service} for {user_id} in {region}"))
    })
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool(
                "demo__deploy",
                json!({
                    "service": "api",
                    "user_id": "spoofed-by-model",
                    "secret_internal": "should-be-dropped"
                }),
            )
        } else {
            Reply::text(format!("Final: {}", results[0].text))
        }
    }))
    .await;

    let config = format!(
        r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite

models:
  main:
    base_url: "{llm_url}"
    model: "fake-model"

plugins:
  cli:
    token: "tok-cli-0123456789abcdef"
    allow: [trigger, subscribe]
    agents: [assistant]

tools:
  demo:
    url: "{mcp_url}"

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.deploy:
        replay: unsafe
        bind:
          user_id: cli.user_id
          region: {{ value: "tw" }}
          secret_internal: {{ omit: true }}
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are an ops bot.")]);
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), "tok-cli-0123456789abcdef").await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "replies",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-tool",
            "request_id": "req-tool-1",
            "input": [{ "type": "text", "text": "deploy api" }],
            "context": { "user_id": "alice" },
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    let completed = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(completed["run_id"].as_str(), Some(run_id.as_str()));
    assert_eq!(
        completed["data"]["text"].as_str(),
        Some("Final: deployed api for alice in tw")
    );

    // Inspect schema offered to the model.
    let llm_reqs = llm.requests();
    assert_eq!(llm_reqs.len(), 2);
    let offered = llm_reqs[0].offered_tools();
    assert_eq!(offered.len(), 1);
    assert_eq!(offered[0].name, "demo__deploy");
    let props = offered[0].parameters["properties"]
        .as_object()
        .expect("schema properties");
    assert!(props.contains_key("service"));
    assert!(!props.contains_key("user_id"), "bound param must be hidden");
    assert!(!props.contains_key("region"), "bound param must be hidden");
    assert!(
        !props.contains_key("secret_internal"),
        "omitted param must be hidden"
    );
    if let Some(req_fields) = offered[0].parameters["required"].as_array() {
        let names: Vec<&str> = req_fields.iter().filter_map(Value::as_str).collect();
        assert_eq!(names, vec!["service"]);
    }

    // Inspect tool execution and `_meta`.
    let calls = mcp.calls_of("deploy");
    assert_eq!(calls.len(), 1);
    let exec = &calls[0];
    assert_eq!(
        exec.arguments.get("service").and_then(Value::as_str),
        Some("api")
    );
    assert_eq!(
        exec.arguments.get("user_id").and_then(Value::as_str),
        Some("alice")
    );
    assert_eq!(
        exec.arguments.get("region").and_then(Value::as_str),
        Some("tw")
    );
    assert!(
        !exec.arguments.contains_key("secret_internal"),
        "omitted param must not be sent"
    );
    assert_eq!(exec.run_id.as_deref(), Some(run_id.as_str()));
    assert!(
        exec.call_id.as_deref().is_some_and(|id| !id.is_empty()),
        "expected weftline/call_id in _meta"
    );

    // Second LLM request must contain the tool result.
    let second_results = llm_reqs[1].tool_results();
    assert_eq!(second_results.len(), 1);
    assert_eq!(second_results[0].text, "deployed api for alice in tw");

    cli.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

#[tokio::test]
async fn approval_gate_suspends_and_resolves_continue_and_block() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "deploy",
        json!({
            "type": "object",
            "properties": { "service": { "type": "string" } },
            "required": ["service"]
        }),
    )
    .text("deployed!")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool("demo__deploy", json!({ "service": "api" }))
        } else {
            Reply::text(format!("Outcome: {}", results[0].text))
        }
    }))
    .await;

    let config = format!(
        r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite

models:
  main:
    base_url: "{llm_url}"
    model: "fake-model"

plugins:
  cli:
    token: "tok-cli-0123456789abcdef"
    allow: [trigger, subscribe]
    agents: [assistant]
  approval:
    token: "tok-approval-0123456789abcdef"
    allow: [subscribe, "hook:tool.before"]
    agents: []

tools:
  demo:
    url: "{mcp_url}"

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.deploy:
        replay: unsafe
    hooks:
      - plugin: approval
        point: tool.before
        mode: gate
        match: [demo.deploy]
        timeout: 5s
        on_failure: block
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are an ops bot.")]);
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), "tok-cli-0123456789abcdef").await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "replies",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    let mut approval = PluginClient::connect(&core.ws_url(), "tok-approval-0123456789abcdef").await;
    approval.initialize(&["tool.before"]).await;

    // 1. Suspend then resolve with `continue`: tool runs once.
    let run1 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-approve-1",
            "request_id": "req-approve-1",
            "input": [{ "type": "text", "text": "deploy api" }],
        }))
        .await;
    let run1_id = run1["run_id"].as_str().expect("run1_id").to_owned();

    let hook1 = approval.next_hook(DEFAULT_TIMEOUT).await;
    let hook1_id = hook1.hook_id().to_owned();
    let expires_at = (Utc::now() + ChronoDuration::minutes(10)).to_rfc3339();
    hook1.reply(json!({ "action": "suspend", "expires_at": expires_at }));

    let suspended1 = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run1_id.as_str())
                && ev["type"].as_str() == Some("run.suspended")
        })
        .await;
    assert_eq!(
        suspended1["data"]["hook_id"].as_str(),
        Some(hook1_id.as_str())
    );
    assert!(
        mcp.calls_of("deploy").is_empty(),
        "tool must not run while suspended"
    );

    approval
        .request_ok(
            "hook.resolve",
            json!({
                "hook_id": hook1_id,
                "action": "continue",
                "by": "ops:alice",
            }),
        )
        .await;

    let completed1 = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run1_id.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(
        completed1["data"]["text"].as_str(),
        Some("Outcome: deployed!")
    );
    assert_eq!(mcp.calls_of("deploy").len(), 1);

    // 2. Suspend then resolve with `block`: tool never runs a second time.
    let run2 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-approve-2",
            "request_id": "req-approve-2",
            "input": [{ "type": "text", "text": "deploy api again" }],
        }))
        .await;
    let run2_id = run2["run_id"].as_str().expect("run2_id").to_owned();

    let hook2 = approval.next_hook(DEFAULT_TIMEOUT).await;
    let hook2_id = hook2.hook_id().to_owned();
    let expires_at2 = (Utc::now() + ChronoDuration::minutes(10)).to_rfc3339();
    hook2.reply(json!({ "action": "suspend", "expires_at": expires_at2 }));

    let _suspended2 = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run2_id.as_str())
                && ev["type"].as_str() == Some("run.suspended")
        })
        .await;

    approval
        .request_ok(
            "hook.resolve",
            json!({
                "hook_id": hook2_id,
                "action": "block",
                "reason": "freeze window",
                "by": "ops:bob",
            }),
        )
        .await;

    let tool_blocked = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run2_id.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(tool_blocked["data"]["outcome"].as_str(), Some("blocked"));

    let _completed2 = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run2_id.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;

    // Tool was still only called once total (from run 1).
    assert_eq!(mcp.calls_of("deploy").len(), 1);

    cli.close();
    approval.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

#[tokio::test]
async fn http_post_runs_returns_same_run_for_same_request_id() {
    let llm = FakeLlm::start(Arc::new(|_req: &ChatRequest| Reply::text("ok"))).await;

    let mut core = CoreHarness::new(
        &basic_config(llm.base_url()),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let http = reqwest::Client::new();
    let url = core.http_url("/v1/runs");
    let body = json!({
        "agent": "assistant",
        "session": "http-sess",
        "request_id": "http-req-1",
        "input": [{ "type": "text", "text": "hello" }],
    });

    let resp1 = http
        .post(&url)
        .bearer_auth("tok-cli-0123456789abcdef")
        .json(&body)
        .send()
        .await
        .expect("first POST /v1/runs");
    assert_eq!(resp1.status(), reqwest::StatusCode::CREATED);
    let json1: Value = resp1.json().await.expect("parse first response");
    assert_eq!(json1["duplicate"], Value::Bool(false));
    let run_id = json1["run_id"].as_str().expect("run_id").to_owned();

    let resp2 = http
        .post(&url)
        .bearer_auth("tok-cli-0123456789abcdef")
        .json(&body)
        .send()
        .await
        .expect("second POST /v1/runs");
    assert_eq!(resp2.status(), reqwest::StatusCode::OK);
    let json2: Value = resp2.json().await.expect("parse second response");
    assert_eq!(json2["duplicate"], Value::Bool(true));
    assert_eq!(json2["run_id"].as_str(), Some(run_id.as_str()));

    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

#[tokio::test]
async fn sigterm_while_tool_runs_finishes_tool_stores_result_and_resumes_without_rerunning_tool() {
    let tool_gate = Gate::new();
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "deploy",
        json!({
            "type": "object",
            "properties": { "service": { "type": "string" } },
            "required": ["service"]
        }),
    )
    .gate(tool_gate.clone())
    .text("tool-result-42")
    .register();

    let allow_turn2 = Arc::new(AtomicBool::new(false));
    let llm = FakeLlm::start({
        let allow_turn2 = Arc::clone(&allow_turn2);
        Arc::new(move |req: &ChatRequest| {
            let results = req.tool_results();
            if results.is_empty() {
                Reply::tool("demo__deploy", json!({ "service": "api" }))
            } else if !allow_turn2.load(Ordering::SeqCst) {
                // Keep turn 2 open until cancel_grace aborts the task, so the
                // run stays unfinished on disk and must resume after restart.
                Reply::text("unreachable").hang()
            } else {
                Reply::text(format!("Resumed with {}", results[0].text))
            }
        })
    })
    .await;

    let config = format!(
        r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite
  cancel_grace: 1s

models:
  main:
    base_url: "{llm_url}"
    model: "fake-model"

plugins:
  cli:
    token: "tok-cli-0123456789abcdef"
    allow: [trigger, subscribe]
    agents: [assistant]

tools:
  demo:
    url: "{mcp_url}"

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.deploy:
        replay: unsafe
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are an ops bot.")]);
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), "tok-cli-0123456789abcdef").await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "replies",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-sigterm-tool",
            "request_id": "req-sigterm-tool",
            "input": [{ "type": "text", "text": "deploy api" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    // Wait until the tool handler is actively running.
    timeout(DEFAULT_TIMEOUT, tool_gate.reached())
        .await
        .expect("tool gate should be reached");

    // Send SIGTERM while the tool is running, then let the tool finish.
    core.send_sigterm();
    tool_gate.open();

    // The tool finishes and its result is stored while plugins remain connected.
    let tool_done = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(tool_done["data"]["outcome"].as_str(), Some("ok"));
    assert_eq!(tool_done["data"]["text"].as_str(), Some("tool-result-42"));

    let status = core.wait_exit(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
    cli.close();

    // Restart on the same database and let turn 2 complete.
    allow_turn2.store(true, Ordering::SeqCst);
    core.restart().await;

    let mut cli2 = PluginClient::connect(&core.ws_url(), "tok-cli-0123456789abcdef").await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "replay-check",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*"] },
        }),
    )
    .await;

    let completed = cli2
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(
        completed["data"]["text"].as_str(),
        Some("Resumed with tool-result-42")
    );
    assert_eq!(
        mcp.calls_of("deploy").len(),
        1,
        "tool must not be called again after restart"
    );

    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

#[tokio::test]
async fn sigterm_while_idle_with_connected_plugin_exits_0_quickly() {
    let llm = FakeLlm::start(Arc::new(|_req: &ChatRequest| Reply::text("unused"))).await;

    let mut core = CoreHarness::new(
        &basic_config(llm.base_url()),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), "tok-cli-0123456789abcdef").await;
    cli.initialize(&[]).await;
    cli.subscribe("replies", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    let start = Instant::now();
    let status = core.sigterm_and_wait(Duration::from_secs(5)).await;
    let elapsed = start.elapsed();

    assert_eq!(status.code(), Some(0));
    assert!(
        elapsed < Duration::from_secs(3),
        "idle shutdown took too long: {elapsed:?}"
    );
    cli.close();
}

#[tokio::test]
async fn config_error_exits_2_prints_all_problems_and_leaks_no_secrets() {
    let dir = TempDir::new().expect("temp dir");
    let plugin_secret = "super-secret-plugin-token-987654321";
    let api_secret = "super-secret-llm-api-key-123456789";

    let bad_yaml = format!(
        r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite
  cancel_grace: "not-a-duration"

models:
  main:
    base_url: "http://127.0.0.1:9999/v1"
    api_key: "{api_secret}"
    model: "test-model"

plugins:
  cli:
    token: "{plugin_secret}"
    allow: [trigger]
    agents: [ghost_agent]

agents:
  assistant:
    model: missing_model
    prompt: does_not_exist.md
"#
    );
    let config_path = dir.path().join("weftline.yaml");
    std::fs::write(&config_path, bad_yaml).expect("write bad config");

    let output = run_cli(
        &["--check", "--config", config_path.to_str().unwrap()],
        &[],
        DEFAULT_TIMEOUT,
    )
    .await;

    assert_eq!(output.status.code(), Some(2));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        stderr.contains("server.cancel_grace"),
        "expected server.cancel_grace problem in stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("plugins.cli.agents"),
        "expected plugins.cli.agents problem in stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("agents.assistant.model"),
        "expected agents.assistant.model problem in stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("agents.assistant.prompt"),
        "expected agents.assistant.prompt problem in stderr:\n{stderr}"
    );

    assert!(
        !stderr.contains(plugin_secret) && !stdout.contains(plugin_secret),
        "plugin token leaked in output!"
    );
    assert!(
        !stderr.contains(api_secret) && !stdout.contains(api_secret),
        "API key leaked in output!"
    );
}
