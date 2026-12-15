mod common;

#[cfg(feature = "test-hooks")]
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
#[cfg(feature = "test-hooks")]
use testkit::ToolCall;
use testkit::{ChatRequest, FakeLlm, FakeMcp, Gate, Reply, wait_until};
use tokio::sync::Mutex;
#[cfg(feature = "test-hooks")]
use tokio::sync::mpsc;
use tokio::time::timeout;

#[cfg(feature = "test-hooks")]
use common::read_runs_for_request;
use common::{
    CoreHarness, DEFAULT_TIMEOUT, PluginClient, assert_killed_by_sigkill,
    assert_legal_run_event_order, assert_no_unfinished_tool_calls_in_llm_history, read_all_events,
    read_run_events, read_tool_calls,
};

const CLI_TOKEN: &str = "tok-cli-crash-0123456789abcdef";
#[cfg(feature = "test-hooks")]
const MUTATOR_TOKEN: &str = "tok-mutator-crash-0123456789ab";
const APPROVER_TOKEN: &str = "tok-approver-crash-0123456789a";

fn simple_tool_config(llm_url: &str, mcp_url: &str, cancel_grace: &str) -> String {
    format!(
        r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite
  cancel_grace: {cancel_grace}

models:
  main:
    base_url: "{llm_url}"
    model: "fake-model"

plugins:
  cli:
    token: "{CLI_TOKEN}"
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
      demo.safe_op:
        replay: safe
      demo.unsafe_op:
        replay: unsafe
"#
    )
}

// ---------------------------------------------------------------------------
// 1. SIGKILL while LLM is streaming, while safe tool runs, while unsafe tool runs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sigkill_while_llm_streaming_resumes_and_completes() {
    let llm_gate = Gate::new();
    let llm_calls = Arc::new(AtomicUsize::new(0));
    let llm = FakeLlm::start({
        let llm_gate = llm_gate.clone();
        let llm_calls = Arc::clone(&llm_calls);
        Arc::new(move |_req: &ChatRequest| {
            let n = llm_calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                Reply::text("Partial streaming response").gate(llm_gate.clone())
            } else {
                Reply::text("Recovered complete response")
            }
        })
    })
    .await;

    let mcp = FakeMcp::start().await;
    let mut core = CoreHarness::new(
        &simple_tool_config(llm.base_url(), mcp.url(), "5s"),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "events",
        json!({ "origin": "self", "types": ["run.*", "message.*"] }),
    )
    .await;

    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-stream-kill",
            "request_id": "req-stream-kill",
            "input": [{ "type": "text", "text": "Tell me a story" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    // Wait until the LLM has sent its first chunk and is held at the gate.
    timeout(DEFAULT_TIMEOUT, llm_gate.reached())
        .await
        .expect("LLM gate should be reached");
    // Also confirm at least one delta reached the client while streaming.
    let delta = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("message.delta")
        })
        .await;
    let first_msg_id = delta["data"]["message_id"]
        .as_str()
        .expect("delta message_id")
        .to_owned();

    // SIGKILL while streaming.
    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();
    llm_gate.open();

    // Restart and wait for completion.
    core.restart().await;
    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "replay",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*", "message.*"] },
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
        Some("Recovered complete response")
    );

    let events = read_run_events(core.db_path(), &run_id).await;
    assert_legal_run_event_order(&events);
    // The completed message must have a new message_id (not the aborted delta's).
    let msg_completed: Vec<_> = events
        .iter()
        .filter(|e| e.kind == "message.completed")
        .collect();
    assert_eq!(msg_completed.len(), 1);
    assert_ne!(
        msg_completed[0].data["message_id"].as_str(),
        Some(first_msg_id.as_str()),
        "restarted LLM call should use a new message_id"
    );
    assert_no_unfinished_tool_calls_in_llm_history(&llm.requests());

    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

#[tokio::test]
async fn sigkill_while_safe_tool_runs_replays_with_same_call_id_and_args() {
    let tool_gate = Gate::new();
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "safe_op",
        json!({
            "type": "object",
            "properties": { "query": { "type": "string" } },
            "required": ["query"]
        }),
    )
    .gate(tool_gate.clone())
    .handler(|args| async move {
        let q = args
            .get("query")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        Ok(format!("safe-result:{q}"))
    })
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool("demo__safe_op", json!({ "query": "status-check" }))
        } else {
            Reply::text(format!("Final: {}", results[0].text))
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &simple_tool_config(llm.base_url(), mcp.url(), "5s"),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-safe-kill",
            "request_id": "req-safe-kill",
            "input": [{ "type": "text", "text": "check status" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    timeout(DEFAULT_TIMEOUT, tool_gate.reached())
        .await
        .expect("safe_op gate should be reached");
    assert_eq!(mcp.calls_of("safe_op").len(), 1);

    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();

    // Open gate so the replayed call after restart completes immediately.
    tool_gate.open();
    core.restart().await;

    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "replay",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*", "tool.*"] },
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
        Some("Final: safe-result:status-check")
    );

    // Safe tool must have run twice, with the exact same call_id and arguments.
    let calls = mcp.calls_of("safe_op");
    assert_eq!(
        calls.len(),
        2,
        "safe tool must be replayed once after SIGKILL"
    );
    assert!(calls[0].call_id.is_some());
    assert_eq!(
        calls[0].call_id, calls[1].call_id,
        "replayed safe tool must reuse the exact same call_id"
    );
    assert_eq!(
        calls[0].arguments, calls[1].arguments,
        "replayed safe tool must receive the exact same arguments"
    );

    let events = read_run_events(core.db_path(), &run_id).await;
    assert_legal_run_event_order(&events);
    assert_no_unfinished_tool_calls_in_llm_history(&llm.requests());

    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

#[tokio::test]
async fn sigkill_while_unsafe_tool_runs_marks_unknown_and_never_reruns() {
    let tool_gate = Gate::new();
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "unsafe_op",
        json!({
            "type": "object",
            "properties": { "target": { "type": "string" } },
            "required": ["target"]
        }),
    )
    .gate(tool_gate.clone())
    .text("deployed-side-effect")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool("demo__unsafe_op", json!({ "target": "prod" }))
        } else {
            Reply::text(format!("Saw result: {}", results[0].text))
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &simple_tool_config(llm.base_url(), mcp.url(), "5s"),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-unsafe-kill",
            "request_id": "req-unsafe-kill",
            "input": [{ "type": "text", "text": "deploy prod" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    timeout(DEFAULT_TIMEOUT, tool_gate.reached())
        .await
        .expect("unsafe_op gate should be reached");
    assert_eq!(mcp.calls_of("unsafe_op").len(), 1);

    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();

    tool_gate.open();
    core.restart().await;

    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "replay",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*", "tool.*"] },
        }),
    )
    .await;

    let tool_done = cli2
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(
        tool_done["data"]["outcome"].as_str(),
        Some("unknown"),
        "interrupted unsafe tool must have outcome `unknown`"
    );

    let _completed = cli2
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;

    assert_eq!(
        mcp.calls_of("unsafe_op").len(),
        1,
        "unsafe tool must have run at most once"
    );

    let events = read_run_events(core.db_path(), &run_id).await;
    assert_legal_run_event_order(&events);
    assert_no_unfinished_tool_calls_in_llm_history(&llm.requests());

    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 2 & 3. Table-driven store crash points + double crash in the same run
// ---------------------------------------------------------------------------

#[cfg(feature = "test-hooks")]
fn full_crash_scenario_config(llm_url: &str, mcp_url: &str) -> String {
    format!(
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
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]
  mutator:
    token: "{MUTATOR_TOKEN}"
    allow: ["hook:run.before", "hook:tool.before"]
    agents: []
  approver:
    token: "{APPROVER_TOKEN}"
    allow: [subscribe, "hook:tool.before"]
    agents: []
    observe: [assistant]

tools:
  demo:
    url: "{mcp_url}"

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.safe_op:
        replay: safe
      demo.unsafe_op:
        replay: unsafe
    hooks:
      - plugin: mutator
        point: run.before
        mode: mutate
        timeout: 5s
        on_failure: continue
      - plugin: mutator
        point: tool.before
        mode: mutate
        match: [demo.safe_op, demo.unsafe_op]
        timeout: 5s
        on_failure: block
      - plugin: approver
        point: tool.before
        mode: gate
        match: [demo.unsafe_op]
        timeout: 5s
        on_failure: block
"#
    )
}

#[cfg(feature = "test-hooks")]
#[derive(Default)]
struct ScenarioTracker {
    run_id: Option<String>,
    run_start_acked: bool,
    approved_args: Option<Value>,
    resolved_hooks: HashSet<String>,
    pending_resolve: HashSet<String>,
}

#[cfg(feature = "test-hooks")]
fn start_run_payload(request_id: &str) -> Value {
    json!({
        "agent": "assistant",
        "session": "s-crash-scenario",
        "request_id": request_id,
        "input": [{ "type": "text", "text": "run both tools" }],
    })
}

/// Runs one phase of the full scenario (until either core crashes or the run
/// reaches a terminal event). Returns `Some(run_id)` if the run finished cleanly,
/// or `None` if core exited mid-run (crash point hit).
#[cfg(feature = "test-hooks")]
async fn drive_scenario_phase(
    core: &mut CoreHarness,
    request_id: &str,
    tracker: Arc<Mutex<ScenarioTracker>>,
    expect_crash: Option<&str>,
) -> Option<String> {
    let ws_url = core.ws_url();

    // Connect hook plugins FIRST so hooks are registered before run progresses.
    let mut mutator = PluginClient::connect(&ws_url, MUTATOR_TOKEN).await;
    mutator.initialize(&["run.before", "tool.before"]).await;

    let mut approver = PluginClient::connect(&ws_url, APPROVER_TOKEN).await;
    approver.initialize(&["tool.before"]).await;

    let mut cli = PluginClient::connect(&ws_url, CLI_TOKEN).await;
    cli.initialize(&[]).await;

    // Subscribe cli from earliest to catch all events (including run.suspended / run.completed).
    let sub_name = format!(
        "cli-sub-{}",
        expect_crash.unwrap_or("final").replace(['.', '#'], "-")
    );
    let _ = cli
        .request_or_disconnect(
            "events.subscribe",
            json!({
                "name": sub_name,
                "from": "earliest",
                "filter": { "origin": "self", "types": ["run.*", "tool.*", "message.*"] },
            }),
        )
        .await;

    let (suspend_tx, mut suspend_rx) = mpsc::unbounded_channel::<String>();

    // Replay any pending hook.resolve from before the crash.
    {
        let t = tracker.lock().await;
        for hook_id in &t.pending_resolve {
            if !t.resolved_hooks.contains(hook_id) {
                let _ = suspend_tx.send(hook_id.clone());
            }
        }
    }

    // Spawn mutator hook handler (deduplicates/idempotently replies).
    let mutator_task = tokio::spawn(async move {
        let mut seen: HashMap<String, Value> = HashMap::new();
        while let Some(hook) = mutator.try_next_hook(Duration::from_secs(30)).await {
            let hook_id = hook.hook_id().to_owned();
            let reply = if let Some(cached) = seen.get(&hook_id) {
                cached.clone()
            } else {
                let r = match hook.params["point"].as_str() {
                    Some("run.before") => json!({
                        "action": "modify",
                        "data": {
                            "instructions": [{ "name": "soul", "text": "Always be concise." }],
                            "background": [{ "name": "ctx", "text": "Crash test run." }]
                        }
                    }),
                    Some("tool.before") => {
                        let mut args = hook.params["data"]["arguments"]
                            .as_object()
                            .cloned()
                            .unwrap_or_default();
                        args.insert("tag".to_owned(), json!("mutated-v1"));
                        json!({
                            "action": "modify",
                            "data": { "arguments": args }
                        })
                    }
                    _ => json!({ "action": "continue" }),
                };
                seen.insert(hook_id, r.clone());
                r
            };
            hook.reply(reply);
        }
    });

    // Spawn approver hook handler (suspends on hook.call, resolves on suspend_rx).
    let approver_tracker = Arc::clone(&tracker);
    let approver_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                maybe_hook = approver.try_next_hook(Duration::from_secs(30)) => {
                    let Some(hook) = maybe_hook else { break };
                    let _hook_id = hook.hook_id().to_owned();
                    let args = hook.params["data"]["arguments"].clone();
                    {
                        let mut t = approver_tracker.lock().await;
                        if let Some(prev) = &t.approved_args {
                            assert_eq!(prev, &args, "gate hook saw different arguments on redelivery");
                        } else {
                            t.approved_args = Some(args);
                        }
                    }
                    let expires_at = (Utc::now() + ChronoDuration::minutes(10)).to_rfc3339();
                    hook.reply(json!({ "action": "suspend", "expires_at": expires_at }));
                }
                maybe_resolve = suspend_rx.recv() => {
                    let Some(hook_id) = maybe_resolve else { break };
                    {
                        let mut t = approver_tracker.lock().await;
                        if t.resolved_hooks.contains(&hook_id) {
                            continue;
                        }
                        t.pending_resolve.insert(hook_id.clone());
                    }
                    match approver.request_or_disconnect(
                        "hook.resolve",
                        json!({
                            "hook_id": hook_id,
                            "action": "continue",
                            "by": "ops:crash-test",
                        }),
                    ).await {
                        Ok(Ok(_)) => {
                            let mut t = approver_tracker.lock().await;
                            t.resolved_hooks.insert(hook_id.clone());
                            t.pending_resolve.remove(&hook_id);
                        }
                        Ok(Err(err)) => {
                            if err["data"]["code"].as_str() == Some("already_resolved") {
                                let mut t = approver_tracker.lock().await;
                                t.resolved_hooks.insert(hook_id.clone());
                                t.pending_resolve.remove(&hook_id);
                            }
                        }
                        Err(()) => {
                            // Disconnected because core crashed during hook.resolve;
                            // keep in pending_resolve so next phase retries it.
                            break;
                        }
                    }
                }
            }
        }
    });

    // Spawn cli task: send run.start if not yet acked, then listen for events.
    let cli_tracker = Arc::clone(&tracker);
    let req_id_owned = request_id.to_owned();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<String>();
    let cli_task = tokio::spawn(async move {
        let need_start = !cli_tracker.lock().await.run_start_acked;
        if need_start {
            match cli
                .request_or_disconnect("run.start", start_run_payload(&req_id_owned))
                .await
            {
                Ok(Ok(val)) => {
                    let rid = val["run_id"].as_str().expect("run_id").to_owned();
                    let mut t = cli_tracker.lock().await;
                    t.run_id = Some(rid);
                    t.run_start_acked = true;
                }
                Ok(Err(err)) => panic!("run.start returned unexpected error: {err}"),
                Err(()) => return, // Core crashed during run.start
            }
        }

        while let Some(ev) = cli.try_next_event(Duration::from_secs(30)).await {
            let ev_type = ev["type"].as_str().unwrap_or("");
            if ev_type == "run.suspended"
                && let Some(hid) = ev["data"]["hook_id"].as_str()
            {
                let _ = suspend_tx.send(hid.to_owned());
            } else if matches!(ev_type, "run.completed" | "run.failed" | "run.cancelled")
                && let Some(rid) = ev["run_id"].as_str()
            {
                let _ = done_tx.send(rid.to_owned());
                return;
            }
        }
    });

    let outcome = if let Some(point) = expect_crash {
        let status = core.wait_exit(DEFAULT_TIMEOUT).await;
        assert_killed_by_sigkill(status, &core.stderr(), Some(point));
        None
    } else {
        let rid = timeout(DEFAULT_TIMEOUT, done_rx)
            .await
            .expect("timed out waiting for run to complete after restart")
            .expect("cli task exited without terminal event");
        Some(rid)
    };

    mutator_task.abort();
    approver_task.abort();
    cli_task.abort();
    for task in [mutator_task, approver_task, cli_task] {
        if let Err(err) = task.await
            && err.is_panic()
        {
            std::panic::resume_unwind(err.into_panic());
        }
    }

    outcome
}

#[cfg(feature = "test-hooks")]
async fn run_crash_point_scenario(crash_points: &[&str]) {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "safe_op",
        json!({
            "type": "object",
            "properties": {
                "item": { "type": "string" },
                "tag": { "type": "string" }
            },
            "required": ["item"]
        }),
    )
    .handler(|args| async move {
        let item = args.get("item").and_then(Value::as_str).unwrap_or("");
        let tag = args.get("tag").and_then(Value::as_str).unwrap_or("");
        Ok(format!("safe:{item}:{tag}"))
    })
    .register();

    mcp.tool(
        "unsafe_op",
        json!({
            "type": "object",
            "properties": {
                "item": { "type": "string" },
                "tag": { "type": "string" }
            },
            "required": ["item"]
        }),
    )
    .handler(|args| async move {
        let item = args.get("item").and_then(Value::as_str).unwrap_or("");
        let tag = args.get("tag").and_then(Value::as_str).unwrap_or("");
        Ok(format!("unsafe:{item}:{tag}"))
    })
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tools([
                ToolCall::new("demo__safe_op", json!({ "item": "alpha" })),
                ToolCall::new("demo__unsafe_op", json!({ "item": "beta" })),
            ])
        } else {
            let summary: Vec<&str> = results.iter().map(|r| r.text.as_str()).collect();
            Reply::text(format!("Done: {}", summary.join(", ")))
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &full_crash_scenario_config(llm.base_url(), mcp.url()),
        &[("prompt.md", "You are a reliable ops agent.")],
    );

    let request_id = format!("req-crash-{}", crash_points.join("+"));
    let tracker = Arc::new(Mutex::new(ScenarioTracker::default()));

    for (idx, point) in crash_points.iter().enumerate() {
        core.set_env("WEFTLINE_TEST_CRASH_AT", *point);
        if idx == 0 {
            core.start().await;
        } else {
            core.restart().await;
        }
        drive_scenario_phase(&mut core, &request_id, Arc::clone(&tracker), Some(point)).await;
    }

    // Final recovery phase with no crash point.
    core.clear_env("WEFTLINE_TEST_CRASH_AT");
    core.restart().await;
    let run_id = drive_scenario_phase(&mut core, &request_id, Arc::clone(&tracker), None)
        .await
        .expect("final phase must complete");

    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));

    // ---- Verify all invariants ----
    // 1. Exactly one run for the request_id.
    let runs = read_runs_for_request(core.db_path(), "cli", &request_id).await;
    assert_eq!(
        runs.len(),
        1,
        "[{crash_points:?}] expected exactly 1 run for request_id, got {runs:?}"
    );
    assert_eq!(runs[0].0, run_id);
    assert_eq!(
        runs[0].1, "completed",
        "[{crash_points:?}] expected run status completed, got {}",
        runs[0].1
    );

    // 2. Exactly one terminal event & legal event order.
    let events = read_run_events(core.db_path(), &run_id).await;
    assert_legal_run_event_order(&events);
    let terminals: Vec<_> = events
        .iter()
        .filter(|e| {
            matches!(
                e.kind.as_str(),
                "run.completed" | "run.failed" | "run.cancelled"
            )
        })
        .collect();
    assert_eq!(
        terminals.len(),
        1,
        "[{crash_points:?}] expected exactly 1 terminal event"
    );
    assert_eq!(terminals[0].kind, "run.completed");

    // 3. Every tool call has exactly one result.
    let tool_calls = read_tool_calls(core.db_path(), &run_id).await;
    assert_eq!(
        tool_calls.len(),
        2,
        "[{crash_points:?}] expected 2 tool calls"
    );
    for tc in &tool_calls {
        assert_eq!(
            tc.status, "done",
            "[{crash_points:?}] tool call not done: {tc:?}"
        );
        assert!(
            tc.result_outcome.is_some(),
            "[{crash_points:?}] tool call missing outcome: {tc:?}"
        );
        let tc_events: Vec<_> = events
            .iter()
            .filter(|e| e.kind == "tool.completed" && e.data["call_id"].as_str() == Some(&tc.id))
            .collect();
        assert_eq!(
            tc_events.len(),
            1,
            "[{crash_points:?}] expected exactly 1 tool.completed event for {}",
            tc.id
        );
    }

    // 4. The unsafe tool ran exactly once, except when core died between
    //    recording the start and sending the call. Its result is lost only when
    //    core died while the call was open.
    let (unsafe_runs, unsafe_outcome) = match crash_points {
        ["start_tool.after_commit#2"] => (0, "unknown"),
        ["finish_tool.before_commit#2"] => (1, "unknown"),
        _ => (1, "ok"),
    };
    let unsafe_calls = mcp.calls_of("unsafe_op");
    assert_eq!(unsafe_calls.len(), unsafe_runs, "[{crash_points:?}]");
    assert_eq!(
        tool_calls[1].result_outcome.as_deref(),
        Some(unsafe_outcome),
        "[{crash_points:?}]"
    );

    // The safe tool always gets a result, with the same call each time.
    assert_eq!(
        tool_calls[0].result_outcome.as_deref(),
        Some("ok"),
        "[{crash_points:?}]"
    );
    let safe_calls = mcp.calls_of("safe_op");
    assert!(!safe_calls.is_empty() && safe_calls.len() <= 2);
    for call in &safe_calls {
        assert_eq!(call.call_id, safe_calls[0].call_id, "[{crash_points:?}]");
        assert_eq!(
            Value::Object(call.arguments.clone()),
            json!({ "item": "alpha", "tag": "mutated-v1" }),
            "[{crash_points:?}]"
        );
    }

    // 5. Approved arguments are the executed arguments.
    let approved = tracker
        .lock()
        .await
        .approved_args
        .clone()
        .expect("gate hook must have been invoked and recorded approved arguments");
    assert_eq!(
        approved,
        json!({ "item": "beta", "tag": "mutated-v1" }),
        "[{crash_points:?}] gate hook should see mutated arguments"
    );
    if let Some(exec) = unsafe_calls.first() {
        assert_eq!(
            Value::Object(exec.arguments.clone()),
            approved,
            "[{crash_points:?}] executed arguments must match approved arguments"
        );
    }

    // 6. LLM never saw an unfinished tool call in the history.
    assert_no_unfinished_tool_calls_in_llm_history(&llm.requests());
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn every_store_crash_point_recovers_cleanly() {
    const ALL_CRASH_POINTS: &[&str] = &[
        "create_run.before_commit",
        "create_run.after_commit",
        "freeze_injections.before_commit",
        "freeze_injections.after_commit",
        "finish_before.before_commit",
        "finish_before.after_commit",
        "record_reply.before_commit",
        "record_reply.after_commit",
        "freeze_arguments.before_commit",
        "freeze_arguments.after_commit",
        "start_tool.before_commit",
        "start_tool.after_commit",
        "finish_tool.before_commit",
        "finish_tool.after_commit",
        "complete_run.before_commit",
        "complete_run.after_commit",
        "open_hook.before_commit",
        "open_hook.after_commit",
        "suspend_hook.before_commit",
        "suspend_hook.after_commit",
        "resolve_hook.before_commit",
        "resolve_hook.after_commit",
        // The first hit belongs to the safe tool or the first answer. These
        // hit the unsafe tool and the last answer.
        "record_reply.before_commit#2",
        "record_reply.after_commit#2",
        "freeze_arguments.before_commit#2",
        "freeze_arguments.after_commit#2",
        "start_tool.before_commit#2",
        "start_tool.after_commit#2",
        "finish_tool.before_commit#2",
        "finish_tool.after_commit#2",
    ];

    for point in ALL_CRASH_POINTS {
        run_crash_point_scenario(&[point]).await;
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn crash_twice_at_different_points_in_same_run() {
    run_crash_point_scenario(&["freeze_arguments.after_commit", "start_tool.after_commit"]).await;
}

// ---------------------------------------------------------------------------
// 4. Killed while suspended: approve, block, and expired while down
// ---------------------------------------------------------------------------

fn approval_only_config(llm_url: &str, mcp_url: &str) -> String {
    format!(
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
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]
  approver:
    token: "{APPROVER_TOKEN}"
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
      demo.unsafe_op:
        replay: unsafe
    hooks:
      - plugin: approver
        point: tool.before
        mode: gate
        match: [demo.unsafe_op]
        timeout: 5s
        on_failure: block
"#
    )
}

#[tokio::test]
async fn killed_while_suspended_then_approved_after_restart() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "unsafe_op",
        json!({
            "type": "object",
            "properties": { "target": { "type": "string" } },
            "required": ["target"]
        }),
    )
    .text("approved-ok")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool("demo__unsafe_op", json!({ "target": "prod" }))
        } else {
            Reply::text(format!("Outcome: {}", results[0].text))
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &approval_only_config(llm.base_url(), mcp.url()),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut approver = PluginClient::connect(&core.ws_url(), APPROVER_TOKEN).await;
    approver.initialize(&["tool.before"]).await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "sub",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-susp-approve",
            "request_id": "req-susp-approve",
            "input": [{ "type": "text", "text": "deploy" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    let hook = approver.next_hook(DEFAULT_TIMEOUT).await;
    let hook_id = hook.hook_id().to_owned();
    let expires_at = (Utc::now() + ChronoDuration::minutes(10)).to_rfc3339();
    hook.reply(json!({ "action": "suspend", "expires_at": expires_at }));

    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.suspended")
    })
    .await;

    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();
    approver.close();

    core.restart().await;
    let mut approver2 = PluginClient::connect(&core.ws_url(), APPROVER_TOKEN).await;
    approver2.initialize(&["tool.before"]).await;
    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "sub2",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*", "tool.*"] },
        }),
    )
    .await;

    approver2
        .request_ok(
            "hook.resolve",
            json!({
                "hook_id": hook_id,
                "action": "continue",
                "by": "ops:alice",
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
        Some("Outcome: approved-ok")
    );
    assert_eq!(mcp.calls_of("unsafe_op").len(), 1);

    let events = read_run_events(core.db_path(), &run_id).await;
    assert_legal_run_event_order(&events);

    cli2.close();
    approver2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

#[tokio::test]
async fn killed_while_suspended_then_blocked_after_restart() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "unsafe_op",
        json!({
            "type": "object",
            "properties": { "target": { "type": "string" } },
            "required": ["target"]
        }),
    )
    .text("should-never-run")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool("demo__unsafe_op", json!({ "target": "prod" }))
        } else {
            Reply::text(format!("Blocked outcome: {}", results[0].text))
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &approval_only_config(llm.base_url(), mcp.url()),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut approver = PluginClient::connect(&core.ws_url(), APPROVER_TOKEN).await;
    approver.initialize(&["tool.before"]).await;
    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "sub",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-susp-block",
            "request_id": "req-susp-block",
            "input": [{ "type": "text", "text": "deploy" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    let hook = approver.next_hook(DEFAULT_TIMEOUT).await;
    let hook_id = hook.hook_id().to_owned();
    let expires_at = (Utc::now() + ChronoDuration::minutes(10)).to_rfc3339();
    hook.reply(json!({ "action": "suspend", "expires_at": expires_at }));

    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.suspended")
    })
    .await;

    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();
    approver.close();

    core.restart().await;
    let mut approver2 = PluginClient::connect(&core.ws_url(), APPROVER_TOKEN).await;
    approver2.initialize(&["tool.before"]).await;
    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "sub2",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*", "tool.*"] },
        }),
    )
    .await;

    approver2
        .request_ok(
            "hook.resolve",
            json!({
                "hook_id": hook_id,
                "action": "block",
                "reason": "denied after restart",
                "by": "ops:bob",
            }),
        )
        .await;

    let tool_ev = cli2
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(tool_ev["data"]["outcome"].as_str(), Some("blocked"));

    cli2.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;
    assert!(
        mcp.calls_of("unsafe_op").is_empty(),
        "blocked tool must never execute"
    );

    let events = read_run_events(core.db_path(), &run_id).await;
    assert_legal_run_event_order(&events);

    cli2.close();
    approver2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

#[tokio::test]
async fn killed_while_suspended_and_expired_while_down_blocks_tool() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "unsafe_op",
        json!({
            "type": "object",
            "properties": { "target": { "type": "string" } },
            "required": ["target"]
        }),
    )
    .text("should-never-run")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool("demo__unsafe_op", json!({ "target": "prod" }))
        } else {
            Reply::text(format!("Expired outcome: {}", results[0].text))
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &approval_only_config(llm.base_url(), mcp.url()),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut approver = PluginClient::connect(&core.ws_url(), APPROVER_TOKEN).await;
    approver.initialize(&["tool.before"]).await;
    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "sub",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-susp-expire",
            "request_id": "req-susp-expire",
            "input": [{ "type": "text", "text": "deploy" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    let hook = approver.next_hook(DEFAULT_TIMEOUT).await;
    let hook_id = hook.hook_id().to_owned();
    let expires_at = Utc::now() + ChronoDuration::milliseconds(800);
    hook.reply(json!({ "action": "suspend", "expires_at": expires_at.to_rfc3339() }));

    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.suspended")
    })
    .await;

    // Kill core while suspended, then wait until wall clock passes expires_at.
    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();
    approver.close();

    wait_until(Duration::from_secs(5), "hook expiry timestamp", || async {
        (Utc::now() > expires_at + ChronoDuration::milliseconds(100)).then_some(())
    })
    .await;

    core.restart().await;
    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "sub2",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*", "tool.*"] },
        }),
    )
    .await;

    let tool_ev = cli2
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(tool_ev["data"]["outcome"].as_str(), Some("blocked"));

    cli2.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;
    assert!(
        mcp.calls_of("unsafe_op").is_empty(),
        "expired suspended tool must never execute"
    );

    // Late resolve must return already_resolved.
    let mut approver2 = PluginClient::connect(&core.ws_url(), APPROVER_TOKEN).await;
    approver2.initialize(&["tool.before"]).await;
    let err = approver2
        .request(
            "hook.resolve",
            json!({ "hook_id": hook_id, "action": "continue" }),
        )
        .await
        .expect_err("late resolve should fail");
    assert_eq!(err["data"]["code"].as_str(), Some("already_resolved"));

    let events = read_run_events(core.db_path(), &run_id).await;
    assert_legal_run_event_order(&events);

    cli2.close();
    approver2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 5. Killed while cancelling: ends as cancelled after restart
// ---------------------------------------------------------------------------

#[tokio::test]
async fn killed_while_cancelling_ends_as_cancelled_after_restart() {
    let tool_gate = Gate::new();
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "unsafe_op",
        json!({
            "type": "object",
            "properties": { "target": { "type": "string" } },
            "required": ["target"]
        }),
    )
    .gate(tool_gate.clone())
    .text("never-finishes-before-kill")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        if req.tool_results().is_empty() {
            Reply::tool("demo__unsafe_op", json!({ "target": "prod" }))
        } else {
            Reply::text("unreachable")
        }
    }))
    .await;

    // Long cancel_grace so the run stays in `cancelling` while we SIGKILL.
    let mut core = CoreHarness::new(
        &simple_tool_config(llm.base_url(), mcp.url(), "30s"),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-cancelling-kill",
            "request_id": "req-cancelling-kill",
            "input": [{ "type": "text", "text": "deploy" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    timeout(DEFAULT_TIMEOUT, tool_gate.reached())
        .await
        .expect("unsafe_op gate should be reached");

    let cancel_res = cli
        .request_ok("run.cancel", json!({ "run_id": run_id }))
        .await;
    assert_eq!(cancel_res["status"].as_str(), Some("cancelling"));

    // SIGKILL while in `cancelling`.
    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();
    tool_gate.open();

    // Restart and confirm the run ends as `cancelled`.
    core.restart().await;
    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "sub-cancel",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*", "tool.*"] },
        }),
    )
    .await;

    cli2.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.cancelled")
    })
    .await;

    let got = cli2
        .request_ok("run.get", json!({ "run_id": run_id }))
        .await;
    assert_eq!(got["status"].as_str(), Some("cancelled"));

    // The interrupted tool call must be finalized in DB so the session stays usable.
    let tcs = read_tool_calls(core.db_path(), &run_id).await;
    assert_eq!(tcs.len(), 1);
    assert_eq!(tcs[0].status, "done");
    assert_eq!(tcs[0].result_outcome.as_deref(), Some("unknown"));

    let events = read_run_events(core.db_path(), &run_id).await;
    assert_legal_run_event_order(&events);

    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 6. Mutate hook with on_failure: block fails and core dies before block is stored
// ---------------------------------------------------------------------------

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn mutate_hook_on_failure_block_crash_before_store_does_not_run_tool() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "unsafe_op",
        json!({
            "type": "object",
            "properties": { "target": { "type": "string" } },
            "required": ["target"]
        }),
    )
    .text("must-never-execute")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool("demo__unsafe_op", json!({ "target": "prod" }))
        } else {
            Reply::text(format!("After block: {}", results[0].text))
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
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]
  mutator:
    token: "{MUTATOR_TOKEN}"
    allow: ["hook:tool.before"]
    agents: []

tools:
  demo:
    url: "{mcp_url}"

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.unsafe_op:
        replay: unsafe
    hooks:
      - plugin: mutator
        point: tool.before
        mode: mutate
        match: [demo.unsafe_op]
        timeout: 5s
        on_failure: block
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    // Crash right before the `tool.completed (blocked)` transaction commits.
    core.set_env("WEFTLINE_TEST_CRASH_AT", "finish_tool.before_commit");
    core.start().await;

    let mut mutator = PluginClient::connect(&core.ws_url(), MUTATOR_TOKEN).await;
    mutator.initialize(&["tool.before"]).await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-mutate-fail",
            "request_id": "req-mutate-fail",
            "input": [{ "type": "text", "text": "deploy prod" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();

    // Mutate hook fails by returning an unexpected/invalid action.
    let hook1 = mutator.next_hook(DEFAULT_TIMEOUT).await;
    hook1.reply(json!({ "action": "bogus_invalid_action" }));

    // Core should try to store the blocked result and hit finish_tool.before_commit.
    let status = core.wait_exit(DEFAULT_TIMEOUT).await;
    assert_killed_by_sigkill(status, &core.stderr(), Some("finish_tool.before_commit"));
    cli.close();
    mutator.close();

    // Restart without crash point; mutator fails again -> tool must NOT run.
    core.clear_env("WEFTLINE_TEST_CRASH_AT");
    core.restart().await;

    let mut mutator2 = PluginClient::connect(&core.ws_url(), MUTATOR_TOKEN).await;
    mutator2.initialize(&["tool.before"]).await;
    let mutator2_task = tokio::spawn(async move {
        while let Some(hook) = mutator2.try_next_hook(DEFAULT_TIMEOUT).await {
            hook.reply(json!({ "action": "bogus_invalid_action" }));
        }
    });

    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "sub-mutate-fail",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*", "tool.*"] },
        }),
    )
    .await;

    let tool_ev = cli2
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(tool_ev["data"]["outcome"].as_str(), Some("blocked"));

    cli2.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    assert!(
        mcp.calls_of("unsafe_op").is_empty(),
        "tool must NOT have run after mutate on_failure:block crash"
    );

    mutator2_task.abort();
    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 7. Queued runs of one session keep their order over a restart
// ---------------------------------------------------------------------------

#[tokio::test]
async fn queued_runs_in_same_session_preserve_order_across_restart() {
    let first_gate = Gate::new();
    let gate_used = Arc::new(AtomicBool::new(false));
    let llm = FakeLlm::start({
        let first_gate = first_gate.clone();
        let gate_used = Arc::clone(&gate_used);
        Arc::new(move |req: &ChatRequest| {
            let text = req.last_user_text().unwrap_or("?");
            if text == "step-1" && !gate_used.swap(true, Ordering::SeqCst) {
                Reply::text(format!("reply-{text}")).gate(first_gate.clone())
            } else {
                Reply::text(format!("reply-{text}"))
            }
        })
    })
    .await;

    let mcp = FakeMcp::start().await;
    let mut core = CoreHarness::new(
        &simple_tool_config(llm.base_url(), mcp.url(), "5s"),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;

    let mut expected_run_ids = Vec::new();
    for i in 1..=5 {
        let res = cli
            .start_run(json!({
                "agent": "assistant",
                "session": "s-ordered-queue",
                "request_id": format!("req-order-{i}"),
                "input": [{ "type": "text", "text": format!("step-{i}") }],
            }))
            .await;
        expected_run_ids.push(res["run_id"].as_str().expect("run_id").to_owned());
    }

    // Wait until run 1 is actively running in LLM while runs 2..=5 are queued.
    timeout(DEFAULT_TIMEOUT, first_gate.reached())
        .await
        .expect("run 1 should reach LLM gate");

    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();
    first_gate.open();

    // Restart and wait for all 5 runs to complete.
    core.restart().await;
    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "order-check",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*"] },
        }),
    )
    .await;

    let mut completed_order = Vec::new();
    while completed_order.len() < 5 {
        let ev = cli2.next_event(DEFAULT_TIMEOUT).await;
        if ev["type"].as_str() == Some("run.completed") {
            let rid = ev["run_id"].as_str().expect("run_id").to_owned();
            if !completed_order.contains(&rid) {
                completed_order.push(rid);
            }
        }
    }

    assert_eq!(
        completed_order, expected_run_ids,
        "queued runs must complete in their original submission order across restart"
    );

    // Also verify run.started order in the DB event log.
    let all_events = read_all_events(core.db_path()).await;
    let started_order: Vec<String> = all_events
        .iter()
        .filter(|e| e.kind == "run.started")
        .filter_map(|e| e.run_id.clone())
        .collect();
    assert_eq!(
        started_order, expected_run_ids,
        "run.started order in DB must match submission order"
    );

    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 8. Subscriptions: ack some, kill core / disconnect plugin, keep writing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn subscription_delivers_all_events_after_ack_across_core_crash() {
    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let text = req.last_user_text().unwrap_or("");
        Reply::text(format!("echo:{text}"))
    }))
    .await;

    let mcp = FakeMcp::start().await;
    let mut core = CoreHarness::new(
        &simple_tool_config(llm.base_url(), mcp.url(), "5s"),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let filter = json!({ "origin": "self", "types": ["run.*", "model.*", "message.completed"] });

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe("durable-sub", filter.clone()).await;

    // Run 1 and Run 2 before crash.
    let r1 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-sub-crash",
            "request_id": "req-sub-1",
            "input": [{ "type": "text", "text": "one" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let r2 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-sub-crash",
            "request_id": "req-sub-2",
            "input": [{ "type": "text", "text": "two" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Collect events until run 1 completes, ack at run 1's run.completed cursor.
    let mut received: Vec<(i64, String, String)> = Vec::new();
    let mut seen_cursors: HashSet<i64> = HashSet::new();
    let last_ack_cursor: u64;
    loop {
        let ev = cli.next_event(DEFAULT_TIMEOUT).await;
        let cursor = ev["cursor"].as_i64().expect("stored event has cursor");
        if seen_cursors.insert(cursor) {
            received.push((
                cursor,
                ev["run_id"].as_str().unwrap().to_owned(),
                ev["type"].as_str().unwrap().to_owned(),
            ));
        }
        if ev["run_id"].as_str() == Some(r1.as_str())
            && ev["type"].as_str() == Some("run.completed")
        {
            last_ack_cursor = u64::try_from(cursor).expect("positive cursor");
            cli.ack("durable-sub", last_ack_cursor).await;
            break;
        }
    }

    // Wait for run 2 to finish in DB (without acking run 2's events), then SIGKILL.
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(r2.as_str()) && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();

    // Restart, start run 3, and reconnect subscription.
    core.restart().await;
    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    let r3 = cli2
        .start_run(json!({
            "agent": "assistant",
            "session": "s-sub-crash",
            "request_id": "req-sub-3",
            "input": [{ "type": "text", "text": "three" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let sub_reply = cli2.subscribe("durable-sub", filter).await;
    assert_eq!(sub_reply["cursor"].as_u64(), Some(last_ack_cursor));

    let mut post_ack_received: Vec<i64> = Vec::new();
    loop {
        let ev = cli2.next_event(DEFAULT_TIMEOUT).await;
        let cursor = ev["cursor"].as_i64().expect("stored event has cursor");
        if seen_cursors.insert(cursor) {
            received.push((
                cursor,
                ev["run_id"].as_str().unwrap().to_owned(),
                ev["type"].as_str().unwrap().to_owned(),
            ));
        }
        if cursor > i64::try_from(last_ack_cursor).unwrap() {
            post_ack_received.push(cursor);
        }
        if ev["run_id"].as_str() == Some(r3.as_str())
            && ev["type"].as_str() == Some("run.completed")
        {
            cli2.ack("durable-sub", u64::try_from(cursor).unwrap())
                .await;
            break;
        }
    }

    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));

    // Compare against all stored events in DB matching the filter.
    let db_events = read_all_events(core.db_path()).await;
    let expected_cursors: Vec<i64> = db_events.iter().map(|e| e.cursor).collect();
    let actual_cursors: Vec<i64> = received.iter().map(|(c, _, _)| *c).collect();
    assert_eq!(
        actual_cursors, expected_cursors,
        "every stored event must arrive in order with none missing"
    );
    let expected_post_ack: Vec<i64> = db_events
        .iter()
        .filter(|e| e.cursor > i64::try_from(last_ack_cursor).unwrap())
        .map(|e| e.cursor)
        .collect();
    assert_eq!(
        post_ack_received, expected_post_ack,
        "every event after the last ack must be delivered in order on reconnect"
    );
}

#[tokio::test]
async fn subscription_delivers_all_events_after_ack_across_plugin_disconnect() {
    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let text = req.last_user_text().unwrap_or("");
        Reply::text(format!("echo:{text}"))
    }))
    .await;

    let mcp = FakeMcp::start().await;
    let mut core = CoreHarness::new(
        &simple_tool_config(llm.base_url(), mcp.url(), "5s"),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    let filter = json!({ "origin": "self", "types": ["run.*", "model.*", "message.completed"] });

    let mut sub_client = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    sub_client.initialize(&[]).await;
    sub_client.subscribe("disconnect-sub", filter.clone()).await;

    // Separate connection triggers runs while subscriber disconnects.
    let mut trigger_client = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    trigger_client.initialize(&[]).await;

    let r1 = trigger_client
        .start_run(json!({
            "agent": "assistant",
            "session": "s-sub-disc",
            "request_id": "req-disc-1",
            "input": [{ "type": "text", "text": "one" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let mut all_cursors: Vec<i64> = Vec::new();
    let mut seen: HashSet<i64> = HashSet::new();
    let last_ack_cursor: u64;
    loop {
        let ev = sub_client.next_event(DEFAULT_TIMEOUT).await;
        let cursor = ev["cursor"].as_i64().expect("cursor");
        if seen.insert(cursor) {
            all_cursors.push(cursor);
        }
        if ev["run_id"].as_str() == Some(r1.as_str())
            && ev["type"].as_str() == Some("run.completed")
        {
            last_ack_cursor = u64::try_from(cursor).unwrap();
            sub_client.ack("disconnect-sub", last_ack_cursor).await;
            break;
        }
    }

    // Disconnect only the subscriber plugin while core keeps running.
    sub_client.close();

    // Write more runs while subscriber is offline.
    let r2 = trigger_client
        .start_run(json!({
            "agent": "assistant",
            "session": "s-sub-disc",
            "request_id": "req-disc-2",
            "input": [{ "type": "text", "text": "two" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let r3 = trigger_client
        .start_run(json!({
            "agent": "assistant",
            "session": "s-sub-disc",
            "request_id": "req-disc-3",
            "input": [{ "type": "text", "text": "three" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Wait until r2 and r3 complete on core before reconnecting subscriber.
    let trigger_client = Arc::new(Mutex::new(trigger_client));
    wait_until(DEFAULT_TIMEOUT, "r3 completed", || {
        let trigger_client = Arc::clone(&trigger_client);
        let r3 = r3.clone();
        async move {
            let g = trigger_client
                .lock()
                .await
                .request_ok("run.get", json!({ "run_id": r3 }))
                .await;
            (g["status"].as_str() == Some("completed")).then_some(())
        }
    })
    .await;
    let trigger_client = Arc::try_unwrap(trigger_client)
        .ok()
        .expect("sole owner")
        .into_inner();
    let _ = r2;

    // Reconnect subscriber and verify every missed event arrives in order.
    let mut sub_client2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    sub_client2.initialize(&[]).await;
    let sub_reply = sub_client2.subscribe("disconnect-sub", filter).await;
    assert_eq!(sub_reply["cursor"].as_u64(), Some(last_ack_cursor));

    let mut post_ack: Vec<i64> = Vec::new();
    loop {
        let ev = sub_client2.next_event(DEFAULT_TIMEOUT).await;
        let cursor = ev["cursor"].as_i64().expect("cursor");
        if seen.insert(cursor) {
            all_cursors.push(cursor);
        }
        if cursor > i64::try_from(last_ack_cursor).unwrap() {
            post_ack.push(cursor);
        }
        if ev["run_id"].as_str() == Some(r3.as_str())
            && ev["type"].as_str() == Some("run.completed")
        {
            sub_client2
                .ack("disconnect-sub", u64::try_from(cursor).unwrap())
                .await;
            break;
        }
    }

    sub_client2.close();
    trigger_client.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));

    let db_events = read_all_events(core.db_path()).await;
    let expected_all: Vec<i64> = db_events.iter().map(|e| e.cursor).collect();
    let expected_post_ack: Vec<i64> = db_events
        .iter()
        .filter(|e| e.cursor > i64::try_from(last_ack_cursor).unwrap())
        .map(|e| e.cursor)
        .collect();
    assert_eq!(all_cursors, expected_all);
    assert_eq!(post_ack, expected_post_ack);
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn reset_session_crash_points_commit_reset_and_event_atomically() {
    for (point, expect_committed) in [
        ("reset_session.before_commit", false),
        ("reset_session.after_commit", true),
    ] {
        let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
            let text = req.last_user_text().unwrap_or("");
            Reply::text(format!("reply:{text}"))
        }))
        .await;
        let mcp = FakeMcp::start().await;
        let mut core = CoreHarness::new(
            &simple_tool_config(llm.base_url(), mcp.url(), "5s"),
            &[("prompt.md", "You are helpful.")],
        );
        core.start().await;

        let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli.initialize(&[]).await;
        let r1 = cli
            .start_run(json!({
                "agent": "assistant",
                "session": "s-reset-crash",
                "request_id": format!("req-1-{point}"),
                "input": [{ "type": "text", "text": "remember-me" }],
            }))
            .await["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let cli_shared = Arc::new(Mutex::new(cli));
        wait_until(DEFAULT_TIMEOUT, "r1 completed", || {
            let cli_shared = Arc::clone(&cli_shared);
            let r1 = r1.clone();
            async move {
                let g = cli_shared
                    .lock()
                    .await
                    .request_ok("run.get", json!({ "run_id": r1 }))
                    .await;
                (g["status"].as_str() == Some("completed")).then_some(())
            }
        })
        .await;
        let cli = Arc::try_unwrap(cli_shared).ok().unwrap().into_inner();
        cli.close();

        // Stop cleanly, then restart armed with the reset_session crash point.
        let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
        assert_eq!(status.code(), Some(0));

        core.set_env("WEFTLINE_TEST_CRASH_AT", point);
        core.restart().await;

        let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli2.initialize(&[]).await;
        let _ = cli2
            .request_or_disconnect("session.reset", json!({ "session": "s-reset-crash" }))
            .await;
        let crash_status = core.wait_exit(DEFAULT_TIMEOUT).await;
        assert!(
            !crash_status.success(),
            "[{point}] expected crash, got {crash_status:?}"
        );
        cli2.close();

        // Inspect SQLite directly: either both reset_after_seq and session.reset event
        // committed, or neither did.
        let reset_after_seq: i64 = {
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(
                    sqlx::sqlite::SqliteConnectOptions::new()
                        .filename(core.db_path())
                        .read_only(true),
                )
                .await
                .unwrap();
            let v: i64 = sqlx::query_scalar(
                "SELECT reset_after_seq FROM sessions WHERE plugin = 'cli' AND name = 's-reset-crash'",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            pool.close().await;
            v
        };
        let reset_events: Vec<_> = read_all_events(core.db_path())
            .await
            .into_iter()
            .filter(|e| e.kind == "session.reset")
            .collect();

        if expect_committed {
            assert!(
                reset_after_seq > 0,
                "[{point}] expected reset_after_seq > 0, got {reset_after_seq}"
            );
            assert_eq!(
                reset_events.len(),
                1,
                "[{point}] expected 1 session.reset event"
            );
            assert_eq!(reset_events[0].run_id, None);
            assert_eq!(reset_events[0].data, json!({}));
        } else {
            assert_eq!(
                reset_after_seq, 0,
                "[{point}] expected reset_after_seq == 0"
            );
            assert!(
                reset_events.is_empty(),
                "[{point}] expected 0 session.reset events, got {reset_events:?}"
            );
        }

        // Restart cleanly and verify follow-up run sees history iff reset did NOT commit.
        core.clear_env("WEFTLINE_TEST_CRASH_AT");
        core.restart().await;
        let mut cli3 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli3.initialize(&[]).await;
        let r2 = cli3
            .start_run(json!({
                "agent": "assistant",
                "session": "s-reset-crash",
                "request_id": format!("req-2-{point}"),
                "input": [{ "type": "text", "text": "after-crash" }],
            }))
            .await["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let cli3_shared = Arc::new(Mutex::new(cli3));
        wait_until(DEFAULT_TIMEOUT, "r2 completed", || {
            let cli3_shared = Arc::clone(&cli3_shared);
            let r2 = r2.clone();
            async move {
                let g = cli3_shared
                    .lock()
                    .await
                    .request_ok("run.get", json!({ "run_id": r2 }))
                    .await;
                (g["status"].as_str() == Some("completed")).then_some(())
            }
        })
        .await;
        let cli3 = Arc::try_unwrap(cli3_shared).ok().unwrap().into_inner();
        cli3.close();

        let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
        assert_eq!(status.code(), Some(0));

        let reqs = llm.requests();
        let last_req = reqs.last().expect("second LLM request");
        let saw_remember = last_req
            .messages
            .iter()
            .any(|m| m.content.as_deref().unwrap_or("").contains("remember-me"));
        assert_eq!(
            saw_remember, !expect_committed,
            "[{point}] history visibility mismatch after restart"
        );
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn model_before_crash_points_and_hook_read_over_websocket() {
    const COMPACTOR_TOKEN: &str = "compactor-token-0123456789abcdef";

    fn model_before_config(llm_url: &str, mcp_url: &str) -> String {
        format!(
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
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]
  compactor:
    token: "{COMPACTOR_TOKEN}"
    allow: ["hook:model.before"]

tools:
  demo:
    url: "{mcp_url}"

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.ping:
        replay: safe
    hooks:
      - plugin: compactor
        point: model.before
        mode: mutate
        timeout: 5s
        on_failure: block
"#
        )
    }

    for point in [
        "finish_model_before.before_commit",
        "finish_model_before.after_commit",
        "finish_model_before.before_commit#2",
        "finish_model_before.after_commit#2",
    ] {
        let is_before_commit = point.contains("before_commit");
        let is_turn_two = point.ends_with("#2");

        let mcp = FakeMcp::start().await;
        mcp.tool(
            "ping",
            json!({
                "type": "object",
                "properties": {},
            }),
        )
        .handler(|_| async { Ok("pong".to_owned()) })
        .register();

        let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
            let text = req.last_user_text().unwrap_or("");
            if text == "seed-history" {
                Reply::text("seed-reply")
            } else if req
                .messages
                .iter()
                .any(|m| m.content.as_deref().unwrap_or("").contains("compacted-t2"))
                || !req.tool_results().is_empty()
            {
                Reply::text("final-after-tool")
            } else {
                Reply::tools([ToolCall::new("demo__ping", json!({}))])
            }
        }))
        .await;

        let mut core = CoreHarness::new(
            &model_before_config(llm.base_url(), mcp.url()),
            &[("prompt.md", "You are helpful.")],
        );
        core.start().await;

        // Seed Run 1 cleanly so Run 2 has history to replace on turn 1.
        let mut compactor = PluginClient::connect(&core.ws_url(), COMPACTOR_TOKEN).await;
        compactor.initialize(&["model.before"]).await;
        let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli.initialize(&[]).await;

        let r1 = cli
            .start_run(json!({
                "agent": "assistant",
                "session": "s-mb-crash",
                "request_id": format!("seed-{point}"),
                "input": [{ "type": "text", "text": "seed-history" }],
            }))
            .await["run_id"]
            .as_str()
            .unwrap()
            .to_owned();

        // Answer Run 1 turn 1 model.before with Continue.
        let h1 = compactor.next_hook(DEFAULT_TIMEOUT).await;
        assert_eq!(h1.params["point"], "model.before");
        h1.reply(json!({ "action": "continue" }));

        let cli_shared = Arc::new(Mutex::new(cli));
        wait_until(DEFAULT_TIMEOUT, "seed run completed", || {
            let cli_shared = Arc::clone(&cli_shared);
            let r1 = r1.clone();
            async move {
                let g = cli_shared
                    .lock()
                    .await
                    .request_ok("run.get", json!({ "run_id": r1 }))
                    .await;
                (g["status"].as_str() == Some("completed")).then_some(())
            }
        })
        .await;
        let cli = Arc::try_unwrap(cli_shared).ok().unwrap().into_inner();
        cli.close();
        compactor.close();

        let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
        assert_eq!(status.code(), Some(0));

        // Restart armed with `point` and start Run 2 (2 turns: tool call + final).
        core.set_env("WEFTLINE_TEST_CRASH_AT", point);
        core.restart().await;

        let mut compactor2 = PluginClient::connect(&core.ws_url(), COMPACTOR_TOKEN).await;
        compactor2.initialize(&["model.before"]).await;
        let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli2.initialize(&[]).await;

        let r2 = cli2
            .start_run(json!({
                "agent": "assistant",
                "session": "s-mb-crash",
                "request_id": format!("run2-{point}"),
                "input": [{ "type": "text", "text": "do-work" }],
            }))
            .await["run_id"]
            .as_str()
            .unwrap()
            .to_owned();

        // Turn 1 model.before: read conversation over real WS via `hook.read` and replace seed-reply!
        let hk_t1 = compactor2.next_hook(DEFAULT_TIMEOUT).await;
        let hk_t1_id = hk_t1.params["hook_id"].as_str().unwrap().to_owned();
        let read_page = compactor2
            .request_ok("hook.read", json!({ "hook_id": hk_t1_id }))
            .await;
        assert_eq!(read_page["next"], Value::Null);
        assert!(
            read_page["entries"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["type"] == "reply" && e["text"] == "seed-reply"),
            "[{point}] hook.read must return seed-reply: {read_page}"
        );
        let seed_msg_id = hk_t1.params["data"]["conversation"][0]["message_id"]
            .as_str()
            .unwrap()
            .to_owned();
        hk_t1.reply(json!({
            "action": "modify",
            "data": {
                "replace_through": seed_msg_id,
                "text": "compacted-t1",
            }
        }));

        let mut hk_t2_id_before_crash: Option<String> = None;
        if is_turn_two {
            // Turn 1 succeeded; wait for turn 2 model.before and replace through turn 1!
            let hk_t2 = compactor2.next_hook(DEFAULT_TIMEOUT).await;
            let id = hk_t2.params["hook_id"].as_str().unwrap().to_owned();
            hk_t2_id_before_crash = Some(id);
            let t1_msg_id = hk_t2.params["data"]["conversation"][0]["message_id"]
                .as_str()
                .unwrap()
                .to_owned();
            hk_t2.reply(json!({
                "action": "modify",
                "data": {
                    "replace_through": t1_msg_id,
                    "text": "compacted-t2",
                }
            }));
        }

        let crash_status = core.wait_exit(DEFAULT_TIMEOUT).await;
        assert!(
            !crash_status.success(),
            "[{point}] expected crash, got {crash_status:?}"
        );
        cli2.close();
        compactor2.close();

        // Restart cleanly without crash point and observe what hooks are asked on recovery.
        core.clear_env("WEFTLINE_TEST_CRASH_AT");
        core.restart().await;

        let mut compactor3 = PluginClient::connect(&core.ws_url(), COMPACTOR_TOKEN).await;
        compactor3.initialize(&["model.before"]).await;
        let mut cli3 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli3.initialize(&[]).await;

        let mut recovery_hook_ids: Vec<(u64, String)> = Vec::new();
        let cli3_shared = Arc::new(Mutex::new(cli3));
        loop {
            let g = cli3_shared
                .lock()
                .await
                .request_ok("run.get", json!({ "run_id": r2 }))
                .await;
            if g["status"].as_str() == Some("completed") {
                break;
            }
            if let Some(hk) = compactor3.try_next_hook(Duration::from_millis(100)).await {
                let turn = hk.params["data"]["turn"].as_u64().unwrap();
                let hid = hk.params["hook_id"].as_str().unwrap().to_owned();
                recovery_hook_ids.push((turn, hid));
                if turn == 1 {
                    let mid = hk.params["data"]["conversation"][0]["message_id"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    hk.reply(json!({
                        "action": "modify",
                        "data": {
                            "replace_through": mid,
                            "text": "compacted-t1",
                        }
                    }));
                } else {
                    let mid = hk.params["data"]["conversation"][0]["message_id"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    hk.reply(json!({
                        "action": "modify",
                        "data": {
                            "replace_through": mid,
                            "text": "compacted-t2",
                        }
                    }));
                }
            }
        }

        let cli3 = Arc::try_unwrap(cli3_shared).ok().unwrap().into_inner();
        cli3.close();
        compactor3.close();
        let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
        assert_eq!(status.code(), Some(0));

        // Verify exact recovery contract:
        match (is_turn_two, is_before_commit) {
            (false, true) => {
                // Crashed before turn 1 commit: turn 1 MUST be asked again with the SAME hook_id, then turn 2.
                assert_eq!(
                    recovery_hook_ids.len(),
                    2,
                    "[{point}] {recovery_hook_ids:?}"
                );
                assert_eq!(recovery_hook_ids[0], (1, hk_t1_id));
                assert_eq!(recovery_hook_ids[1].0, 2);
            }
            (false, false) => {
                // Crashed after turn 1 commit: turn 1 MUST NOT be asked again; only turn 2 is asked.
                assert_eq!(
                    recovery_hook_ids.len(),
                    1,
                    "[{point}] {recovery_hook_ids:?}"
                );
                assert_eq!(recovery_hook_ids[0].0, 2);
            }
            (true, true) => {
                // Crashed before turn 2 commit: turn 2 MUST be asked again with the SAME hook_id!
                assert_eq!(
                    recovery_hook_ids.len(),
                    1,
                    "[{point}] {recovery_hook_ids:?}"
                );
                assert_eq!(recovery_hook_ids[0], (2, hk_t2_id_before_crash.unwrap()));
            }
            (true, false) => {
                // Crashed after turn 2 commit: NEITHER turn 1 nor turn 2 is asked again!
                assert!(
                    recovery_hook_ids.is_empty(),
                    "[{point}] expected no hooks asked after commit, got {recovery_hook_ids:?}"
                );
            }
        }

        // Verify the final LLM request used the committed `compacted-t2` replacement!
        let reqs = llm.requests();
        let last_req = reqs.last().expect("final LLM request");
        assert!(
            last_req.messages.iter().any(|m| m
                .content
                .as_deref()
                .unwrap_or("")
                .contains("compacted-t2")),
            "[{point}] final LLM request must contain compacted-t2: {:?}",
            last_req.messages
        );
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn steer_and_deliver_crash_points_never_lose_or_duplicate_messages() {
    for point in [
        "steer_run.before_commit",
        "steer_run.after_commit",
        "deliver_steered.before_commit",
        "deliver_steered.after_commit",
    ] {
        let is_steer_before = point == "steer_run.before_commit";

        let mcp = FakeMcp::start().await;
        let tool_gate = Arc::new(tokio::sync::Notify::new());
        let tool_entered = Arc::new(tokio::sync::Notify::new());
        let gate_c = Arc::clone(&tool_gate);
        let entered_c = Arc::clone(&tool_entered);
        mcp.tool(
            "hold",
            json!({
                "type": "object",
                "properties": {},
            }),
        )
        .handler(move |_| {
            let gate_c = Arc::clone(&gate_c);
            let entered_c = Arc::clone(&entered_c);
            async move {
                entered_c.notify_one();
                gate_c.notified().await;
                Ok("held-ok".to_owned())
            }
        })
        .register();

        let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
            let saw_steered = req.messages.iter().any(|m| {
                m.content
                    .as_deref()
                    .unwrap_or("")
                    .contains("STEER_CRASH_MSG")
            });
            if saw_steered {
                Reply::text("got-steered")
            } else if req.tool_results().is_empty() {
                Reply::tools([ToolCall::new("demo__hold", json!({}))])
            } else {
                Reply::text("done-no-steer")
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
    token: "{CLI_TOKEN}"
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
      demo.hold:
        replay: safe
"#,
            llm_url = llm.base_url(),
            mcp_url = mcp.url(),
        );

        let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
        core.set_env("WEFTLINE_TEST_CRASH_AT", point);
        core.start().await;

        let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli.initialize(&[]).await;

        let run_id = cli
            .start_run(json!({
                "agent": "assistant",
                "session": "s-st-crash",
                "request_id": format!("init-{point}"),
                "input": [{ "type": "text", "text": "go" }],
            }))
            .await["run_id"]
            .as_str()
            .unwrap()
            .to_owned();

        // Wait until turn 1's tool call is running so the run is definitely active.
        tool_entered.notified().await;

        let steer_req_id = format!("steer-{point}");
        let steer_params = json!({
            "agent": "assistant",
            "session": "s-st-crash",
            "request_id": steer_req_id,
            "input": [{ "type": "text", "text": "STEER_CRASH_MSG" }],
            "when_busy": "steer",
        });

        if point.starts_with("steer_run.") {
            let _ = cli
                .request_or_disconnect("run.start", steer_params.clone())
                .await;
            let crash_status = core.wait_exit(DEFAULT_TIMEOUT).await;
            assert!(!crash_status.success(), "[{point}] expected crash");
            tool_gate.notify_waiters();
        } else {
            let steer_reply = cli.start_run(steer_params.clone()).await;
            assert_eq!(steer_reply["steered"], json!(true));
            tool_gate.notify_one();
            let crash_status = core.wait_exit(DEFAULT_TIMEOUT).await;
            assert!(!crash_status.success(), "[{point}] expected crash");
        }
        cli.close();

        // Restart cleanly without crash point.
        core.clear_env("WEFTLINE_TEST_CRASH_AT");
        core.restart().await;

        let gate_bg = Arc::clone(&tool_gate);
        let releaser = tokio::spawn(async move {
            for _ in 0..40 {
                gate_bg.notify_waiters();
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        });

        let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli2.initialize(&[]).await;

        let mut watch_run_ids = vec![run_id.clone()];
        if point.starts_with("steer_run.") {
            let retry = cli2.start_run(steer_params).await;
            if is_steer_before {
                assert_eq!(retry["duplicate"], json!(false), "[{point}] {retry}");
                if let Some(rid) = retry["run_id"].as_str()
                    && rid != run_id
                {
                    watch_run_ids.push(rid.to_owned());
                }
            } else {
                assert_eq!(retry["duplicate"], json!(true), "[{point}] {retry}");
                assert_eq!(retry["steered"], json!(true), "[{point}] {retry}");
            }
        }

        let cli2_shared = Arc::new(Mutex::new(cli2));
        for target_rid in watch_run_ids {
            wait_until(DEFAULT_TIMEOUT, "run completed", || {
                let cli2_shared = Arc::clone(&cli2_shared);
                let target_rid = target_rid.clone();
                async move {
                    let g = cli2_shared
                        .lock()
                        .await
                        .request_ok("run.get", json!({ "run_id": target_rid }))
                        .await;
                    (g["status"].as_str() == Some("completed")).then_some(())
                }
            })
            .await;
        }
        let cli2 = Arc::try_unwrap(cli2_shared).ok().unwrap().into_inner();
        cli2.close();
        releaser.abort();

        let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
        assert_eq!(status.code(), Some(0));

        let events = read_run_events(core.db_path(), &run_id).await;
        assert_legal_run_event_order(&events);
        let steered_events: Vec<_> = events.iter().filter(|e| e.kind == "run.steered").collect();
        if !is_steer_before {
            assert_eq!(
                steered_events.len(),
                1,
                "[{point}] expected exactly 1 run.steered event, got {steered_events:?}"
            );
            assert_eq!(steered_events[0].data["turn"], json!(2));
        }

        let reqs = llm.requests();
        let saw_count = reqs
            .iter()
            .filter(|r| {
                r.messages.iter().any(|m| {
                    m.content
                        .as_deref()
                        .unwrap_or("")
                        .contains("STEER_CRASH_MSG")
                })
            })
            .count();
        assert!(
            saw_count >= 1,
            "[{point}] LLM must have received STEER_CRASH_MSG"
        );
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn crash_points_upload_blob_and_create_run_with_blob() {
    use sqlx::Row;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

    let png = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 7, 8, 9];
    let http = reqwest::Client::new();

    let count_blobs = |db_path: std::path::PathBuf| async move {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&db_path)
                    .read_only(true),
            )
            .await
            .expect("open db");
        let rows: Vec<(String, i64)> = sqlx::query("SELECT id, used FROM blobs")
            .fetch_all(&pool)
            .await
            .expect("query blobs")
            .into_iter()
            .map(|r| (r.get("id"), r.get("used")))
            .collect();
        pool.close().await;
        rows
    };

    // 1. upload_blob.before_commit & upload_blob.after_commit
    for point in ["upload_blob.before_commit", "upload_blob.after_commit"] {
        let llm = FakeLlm::start(Arc::new(|_req: &ChatRequest| Reply::text("ok"))).await;
        let cfg = format!(
            r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite
  cancel_grace: 200ms
models:
  main:
    base_url: "{}"
    model: "fake-vision"
    vision: true
plugins:
  cli:
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]
agents:
  assistant:
    model: main
    prompt: prompt.md
"#,
            llm.base_url()
        );
        let mut core = CoreHarness::new(&cfg, &[("prompt.md", "You are helpful.")]);
        core.set_env("WEFTLINE_TEST_CRASH_AT", point);
        core.start().await;

        let _ = http
            .post(core.http_url("/v1/blobs"))
            .bearer_auth(CLI_TOKEN)
            .header("content-type", "image/png")
            .body(png.clone())
            .send()
            .await;
        let crash_status = core.wait_exit(DEFAULT_TIMEOUT).await;
        assert!(!crash_status.success(), "[{point}] expected crash");

        core.clear_env("WEFTLINE_TEST_CRASH_AT");
        core.restart().await;

        let rows = count_blobs(core.db_path().to_path_buf()).await;
        if point == "upload_blob.before_commit" {
            assert!(
                rows.is_empty(),
                "[{point}] uncommitted blob must not exist: {rows:?}"
            );
        } else {
            assert_eq!(rows.len(), 1, "[{point}] committed blob must persist");
            assert_eq!(rows[0].1, 0, "[{point}] committed blob must have used=0");
        }

        let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
        assert_eq!(status.code(), Some(0));
    }

    // 2. create_run.before_commit & create_run.after_commit with an image blob
    for point in ["create_run.before_commit", "create_run.after_commit"] {
        let saw_image = Arc::new(AtomicBool::new(false));
        let llm = FakeLlm::start({
            let saw_image = Arc::clone(&saw_image);
            Arc::new(move |req: &ChatRequest| {
                if !req.images().is_empty() {
                    saw_image.store(true, Ordering::SeqCst);
                }
                Reply::text("done-with-img")
            })
        })
        .await;
        let cfg = format!(
            r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite
  cancel_grace: 200ms
models:
  main:
    base_url: "{}"
    model: "fake-vision"
    vision: true
plugins:
  cli:
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]
agents:
  assistant:
    model: main
    prompt: prompt.md
"#,
            llm.base_url()
        );
        let mut core = CoreHarness::new(&cfg, &[("prompt.md", "You are helpful.")]);
        core.start().await;

        // Upload the blob cleanly first.
        let resp = http
            .post(core.http_url("/v1/blobs"))
            .bearer_auth(CLI_TOKEN)
            .header("content-type", "image/png")
            .body(png.clone())
            .send()
            .await
            .expect("upload blob");
        assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
        let blob_id = resp.json::<Value>().await.unwrap()["blob_id"]
            .as_str()
            .unwrap()
            .to_owned();

        // Restart with crash point armed for create_run.
        let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
        assert_eq!(status.code(), Some(0));
        core.set_env("WEFTLINE_TEST_CRASH_AT", point);
        core.restart().await;

        let run_params = json!({
            "agent": "assistant",
            "session": "s-blob-crash",
            "request_id": "req-blob-crash",
            "input": [{ "type": "image", "blob_id": blob_id }],
        });

        let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli.initialize(&[]).await;
        let _ = cli
            .request_or_disconnect("run.start", run_params.clone())
            .await;
        let crash_status = core.wait_exit(DEFAULT_TIMEOUT).await;
        assert!(!crash_status.success(), "[{point}] expected crash");
        cli.close();

        // Inspect DB right after crash before restart!
        let rows = count_blobs(core.db_path().to_path_buf()).await;
        assert_eq!(rows.len(), 1);
        if point == "create_run.before_commit" {
            assert_eq!(rows[0].1, 0, "[{point}] blob must stay unused on rollback");
        } else {
            assert_eq!(
                rows[0].1, 1,
                "[{point}] blob must be marked used atomically"
            );
        }

        // Restart cleanly and retry the exact same request_id!
        core.clear_env("WEFTLINE_TEST_CRASH_AT");
        core.restart().await;
        let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
        cli2.initialize(&[]).await;
        let retry = cli2.start_run(run_params).await;
        if point == "create_run.before_commit" {
            assert_eq!(retry["duplicate"], json!(false), "[{point}] {retry}");
        } else {
            assert_eq!(retry["duplicate"], json!(true), "[{point}] {retry}");
        }
        let run_id = retry["run_id"].as_str().unwrap().to_owned();

        let cli2_shared = Arc::new(Mutex::new(cli2));
        wait_until(DEFAULT_TIMEOUT, "blob run completed", || {
            let cli2_shared = Arc::clone(&cli2_shared);
            let run_id = run_id.clone();
            async move {
                let g = cli2_shared
                    .lock()
                    .await
                    .request_ok("run.get", json!({ "run_id": run_id }))
                    .await;
                (g["status"].as_str() == Some("completed")).then_some(())
            }
        })
        .await;
        let cli2 = Arc::try_unwrap(cli2_shared).ok().unwrap().into_inner();
        cli2.close();

        assert!(
            saw_image.load(Ordering::SeqCst),
            "[{point}] model must have received the uploaded image"
        );
        let rows_after = count_blobs(core.db_path().to_path_buf()).await;
        assert_eq!(
            rows_after[0].1, 1,
            "[{point}] blob must be used after completion"
        );

        let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
        assert_eq!(status.code(), Some(0));
    }
}
