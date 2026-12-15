mod common;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use testkit::{ChatRequest, FakeLlm, FakeMcp, Gate, Reply, wait_until};
use tokio::time::timeout;

use common::{
    CoreHarness, DEFAULT_TIMEOUT, PluginClient, assert_killed_by_sigkill,
    assert_legal_run_event_order, read_all_events,
};

const CLI_TOKEN: &str = "tok-cli-load-0123456789abcdef";

// ---------------------------------------------------------------------------
// 1. 20 sessions, several runs each, at once:
//    order within session, real overlap between sessions, within all limits
// ---------------------------------------------------------------------------

#[tokio::test]
async fn twenty_sessions_concurrent_respect_session_order_overlap_and_all_limits() {
    const NUM_SESSIONS: usize = 20;
    const RUNS_PER_SESSION: usize = 3;
    const TOTAL_RUNS: usize = NUM_SESSIONS * RUNS_PER_SESSION;
    const LLM_LIMIT: usize = 4;
    const TOOL_LIMIT: usize = 3;
    const PER_USER_RUNNING_LIMIT: usize = 2;

    // Gates for two different sessions to prove real concurrent overlap without timing.
    let overlap_gate_0 = Gate::new();
    let overlap_gate_1 = Gate::new();
    let gate_0_used = Arc::new(AtomicUsize::new(0));
    let gate_1_used = Arc::new(AtomicUsize::new(0));

    let llm = FakeLlm::start({
        let overlap_gate_0 = overlap_gate_0.clone();
        let overlap_gate_1 = overlap_gate_1.clone();
        let gate_0_used = Arc::clone(&gate_0_used);
        let gate_1_used = Arc::clone(&gate_1_used);
        Arc::new(move |req: &ChatRequest| {
            let user_text = req.last_user_text().unwrap_or("");
            let results = req.tool_results();
            if results.is_empty() {
                let reply = Reply::tool("demo__work", json!({ "tag": user_text }));
                if user_text == "s00-r0" && gate_0_used.fetch_add(1, Ordering::SeqCst) == 0 {
                    reply.gate(overlap_gate_0.clone())
                } else if user_text == "s01-r0" && gate_1_used.fetch_add(1, Ordering::SeqCst) == 0 {
                    reply.gate(overlap_gate_1.clone())
                } else {
                    reply
                }
            } else {
                Reply::text(format!("done:{user_text}:{}", results[0].text))
            }
        })
    })
    .await;

    // Track per-user active tool concurrency inside the fake MCP server.
    struct UserConcurrency {
        current: HashMap<String, usize>,
        max: HashMap<String, usize>,
    }
    let user_conc = Arc::new(Mutex::new(UserConcurrency {
        current: HashMap::new(),
        max: HashMap::new(),
    }));

    let mcp = FakeMcp::start().await;
    mcp.tool(
        "work",
        json!({
            "type": "object",
            "properties": {
                "tag": { "type": "string" },
                "user_id": { "type": "string" }
            },
            "required": ["tag", "user_id"]
        }),
    )
    .handler({
        let user_conc = Arc::clone(&user_conc);
        move |args| {
            let user_conc = Arc::clone(&user_conc);
            async move {
                let tag = args
                    .get("tag")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let uid = args
                    .get("user_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                {
                    let mut st = user_conc.lock().unwrap_or_else(|e| e.into_inner());
                    let cur = st.current.entry(uid.clone()).or_insert(0);
                    *cur += 1;
                    let cur_val = *cur;
                    let max = st.max.entry(uid.clone()).or_insert(0);
                    if cur_val > *max {
                        *max = cur_val;
                    }
                }
                // Yield once to give concurrent tasks a chance to overlap if limits were broken.
                tokio::task::yield_now().await;
                {
                    let mut st = user_conc.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(cur) = st.current.get_mut(&uid) {
                        *cur -= 1;
                    }
                }
                Ok(format!("worked:{tag}"))
            }
        }
    })
    .register();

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

limits:
  llm:
    concurrency: {LLM_LIMIT}
  queue:
    max: 200
  per_context:
    - key: cli.user_id
      running: {PER_USER_RUNNING_LIMIT}
      queued: 100
  tools:
    demo:
      concurrency: {TOOL_LIMIT}

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.work:
        replay: safe
        bind:
          user_id: cli.user_id
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut sub = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    sub.initialize(&[]).await;
    sub.subscribe("all", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    // Submit all 20 sessions x 3 runs = 60 runs on one connection in interleaved order,
    // ensuring s00-r0 and s01-r0 are submitted first so they hit the overlap gates.
    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;

    let mut session_runs: HashMap<String, Vec<String>> = HashMap::new();
    let mut run_to_user: HashMap<String, String> = HashMap::new();
    for r in 0..RUNS_PER_SESSION {
        for s in 0..NUM_SESSIONS {
            let sess = format!("sess-{s:02}");
            let user_id = format!("user-{}", s % 5); // 5 users x 4 sessions each
            let res = cli
                .start_run(json!({
                    "agent": "assistant",
                    "session": sess,
                    "request_id": format!("req-s{s:02}-r{r}"),
                    "input": [{ "type": "text", "text": format!("s{s:02}-r{r}") }],
                    "context": { "user_id": user_id },
                }))
                .await;
            let run_id = res["run_id"].as_str().expect("run_id").to_owned();
            session_runs
                .entry(format!("cli/{sess}"))
                .or_default()
                .push(run_id.clone());
            run_to_user.insert(run_id, user_id);
        }
    }

    // Prove real overlap between sess-00 and sess-01 via gates (both in LLM simultaneously).
    timeout(DEFAULT_TIMEOUT, overlap_gate_0.reached())
        .await
        .expect("sess-00 should reach overlap gate");
    timeout(DEFAULT_TIMEOUT, overlap_gate_1.reached())
        .await
        .expect("sess-01 should reach overlap gate while sess-00 is still held");
    assert!(
        llm.max_concurrent() >= 2,
        "expected real concurrent overlap in FakeLlm, got max_concurrent={}",
        llm.max_concurrent()
    );
    overlap_gate_0.open();
    overlap_gate_1.open();

    // Wait for all 60 runs to complete.
    let mut completed: HashSet<String> = HashSet::new();
    timeout(Duration::from_secs(60), async {
        while completed.len() < TOTAL_RUNS {
            let ev = sub.next_event(Duration::from_secs(30)).await;
            if ev["type"].as_str() == Some("run.completed") {
                completed.insert(ev["run_id"].as_str().unwrap().to_owned());
            }
        }
    })
    .await
    .expect("all 60 runs should complete within 60s");

    cli.close();
    sub.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));

    // Verify limits as measured by the fakes.
    assert!(
        llm.max_concurrent() <= LLM_LIMIT,
        "LLM concurrency {} exceeded limit {LLM_LIMIT}",
        llm.max_concurrent()
    );
    assert!(
        mcp.max_concurrent() <= TOOL_LIMIT,
        "MCP tool concurrency {} exceeded limit {TOOL_LIMIT}",
        mcp.max_concurrent()
    );
    {
        let st = user_conc.lock().unwrap_or_else(|e| e.into_inner());
        for (uid, max_c) in &st.max {
            assert!(
                *max_c <= PER_USER_RUNNING_LIMIT,
                "user {uid} tool concurrency {max_c} exceeded per_context limit {PER_USER_RUNNING_LIMIT}"
            );
        }
    }

    // Verify strict per-session order AND per_context running limit from DB event log.
    let all_events = read_all_events(core.db_path()).await;
    let mut active_by_user: HashMap<String, usize> = HashMap::new();
    let mut started_cursor: HashMap<String, i64> = HashMap::new();
    let mut completed_cursor: HashMap<String, i64> = HashMap::new();

    for ev in &all_events {
        match ev.kind.as_str() {
            "run.started" => {
                let run_id = ev.run_id.as_ref().expect("run.started has run_id");
                started_cursor.insert(run_id.clone(), ev.cursor);
                let uid = &run_to_user[run_id];
                let count = active_by_user.entry(uid.clone()).or_insert(0);
                *count += 1;
                assert!(
                    *count <= PER_USER_RUNNING_LIMIT,
                    "user {uid} had {count} runs simultaneously running (limit {PER_USER_RUNNING_LIMIT})"
                );
            }
            "run.completed" | "run.failed" | "run.cancelled" => {
                let run_id = ev.run_id.as_ref().expect("terminal event has run_id");
                completed_cursor.insert(run_id.clone(), ev.cursor);
                let uid = &run_to_user[run_id];
                if let Some(count) = active_by_user.get_mut(uid) {
                    *count -= 1;
                }
            }
            _ => {}
        }
    }

    for (sess, run_ids) in &session_runs {
        assert_eq!(run_ids.len(), RUNS_PER_SESSION);
        for pair in run_ids.windows(2) {
            let prev_done = completed_cursor[&pair[0]];
            let next_start = started_cursor[&pair[1]];
            assert!(
                prev_done < next_start,
                "session {sess} violated order: {} completed at {prev_done}, {} started at {next_start}",
                pair[0],
                pair[1]
            );
        }
    }
}

// ---------------------------------------------------------------------------
// 2. One user fills their per_context queue and gets overloaded; others go on
// ---------------------------------------------------------------------------

#[tokio::test]
async fn per_context_queue_overload_rejects_full_user_while_other_users_proceed() {
    let user_a_gate = Gate::new();
    let gate_used = Arc::new(AtomicUsize::new(0));
    let llm = FakeLlm::start({
        let user_a_gate = user_a_gate.clone();
        let gate_used = Arc::clone(&gate_used);
        Arc::new(move |req: &ChatRequest| {
            let text = req.last_user_text().unwrap_or("");
            if text == "a-1" && gate_used.fetch_add(1, Ordering::SeqCst) == 0 {
                Reply::text("reply-a-1").gate(user_a_gate.clone())
            } else {
                Reply::text(format!("reply-{text}"))
            }
        })
    })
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

limits:
  llm:
    concurrency: 4
  per_context:
    - key: cli.user_id
      running: 1
      queued: 2

agents:
  assistant:
    model: main
    prompt: prompt.md
"#,
        llm_url = llm.base_url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe("sub", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    // User A: 1 running (held at gate) + 2 queued = full.
    let a1 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-a-1",
            "request_id": "req-a-1",
            "input": [{ "type": "text", "text": "a-1" }],
            "context": { "user_id": "alice" },
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    timeout(DEFAULT_TIMEOUT, user_a_gate.reached())
        .await
        .expect("a-1 should reach LLM gate");

    let a2 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-a-2",
            "request_id": "req-a-2",
            "input": [{ "type": "text", "text": "a-2" }],
            "context": { "user_id": "alice" },
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let a3 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-a-3",
            "request_id": "req-a-3",
            "input": [{ "type": "text", "text": "a-3" }],
            "context": { "user_id": "alice" },
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 4th run for alice must be rejected with `overloaded`.
    let err = cli
        .request(
            "run.start",
            json!({
                "agent": "assistant",
                "session": "s-a-4",
                "request_id": "req-a-4",
                "input": [{ "type": "text", "text": "a-4" }],
                "context": { "user_id": "alice" },
            }),
        )
        .await
        .expect_err("4th run for alice must be overloaded");
    assert_eq!(err["data"]["code"].as_str(), Some("overloaded"));

    // Meanwhile, bob proceeds and completes even though alice is blocked and overloaded!
    let b1 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-b-1",
            "request_id": "req-b-1",
            "input": [{ "type": "text", "text": "b-1" }],
            "context": { "user_id": "bob" },
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(b1.as_str()) && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    // Release alice's gate and confirm all 3 of alice's runs complete.
    user_a_gate.open();
    let mut alice_done: HashSet<String> = HashSet::new();
    while alice_done.len() < 3 {
        let ev = cli.next_event(DEFAULT_TIMEOUT).await;
        if ev["type"].as_str() == Some("run.completed") {
            let rid = ev["run_id"].as_str().unwrap().to_owned();
            if rid == a1 || rid == a2 || rid == a3 {
                alice_done.insert(rid);
            }
        }
    }

    cli.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 3. One session cannot starve others; reserved LLM slot stays usable
// ---------------------------------------------------------------------------

#[tokio::test]
async fn one_session_with_many_runs_cannot_starve_other_sessions() {
    // With LLM concurrency = 1, a busy session running a multi-turn tool loop
    // must not starve other sessions waiting for the LLM slot.
    let first_gate = Gate::new();
    let gate_used = Arc::new(AtomicUsize::new(0));
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "ping",
        json!({
            "type": "object",
            "properties": { "n": { "type": "integer" } },
            "required": ["n"]
        }),
    )
    .text("pong")
    .register();

    let llm = FakeLlm::start({
        let first_gate = first_gate.clone();
        let gate_used = Arc::clone(&gate_used);
        Arc::new(move |req: &ChatRequest| {
            let text = req.last_user_text().unwrap_or("");
            if text == "greedy" {
                let done_tools = req.tool_results().len();
                if done_tools < 5 {
                    let reply = Reply::tool("demo__ping", json!({ "n": done_tools }));
                    if done_tools == 0 && gate_used.fetch_add(1, Ordering::SeqCst) == 0 {
                        reply.gate(first_gate.clone())
                    } else {
                        reply
                    }
                } else {
                    Reply::text("greedy-finished")
                }
            } else {
                Reply::text(format!("other-finished:{text}"))
            }
        })
    })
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

limits:
  llm:
    concurrency: 1

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.ping:
        replay: safe
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe("sub", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    // Start the greedy 6-turn session and hold its first LLM call at the gate.
    let greedy_id = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-greedy",
            "request_id": "req-greedy",
            "input": [{ "type": "text", "text": "greedy" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    timeout(DEFAULT_TIMEOUT, first_gate.reached())
        .await
        .expect("greedy turn 1 should reach LLM gate");

    // While greedy holds the only LLM slot, submit 3 runs on other sessions.
    let mut other_ids = Vec::new();
    for i in 1..=3 {
        let rid = cli
            .start_run(json!({
                "agent": "assistant",
                "session": format!("s-other-{i}"),
                "request_id": format!("req-other-{i}"),
                "input": [{ "type": "text", "text": format!("other-{i}") }],
            }))
            .await["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        other_ids.push(rid);
    }

    // Also queue 3 more runs behind greedy on s-greedy.
    for i in 2..=4 {
        cli.start_run(json!({
            "agent": "assistant",
            "session": "s-greedy",
            "request_id": format!("req-greedy-{i}"),
            "input": [{ "type": "text", "text": format!("greedy-extra-{i}") }],
        }))
        .await;
    }

    // Release greedy's first LLM call. The other sessions must complete BEFORE
    // greedy finishes all its remaining turns.
    first_gate.open();

    let mut completion_order: Vec<String> = Vec::new();
    while completion_order.len() < 7 {
        let ev = cli.next_event(DEFAULT_TIMEOUT).await;
        if ev["type"].as_str() == Some("run.completed") {
            completion_order.push(ev["run_id"].as_str().unwrap().to_owned());
        }
    }

    let greedy_pos = completion_order
        .iter()
        .position(|id| id == &greedy_id)
        .expect("greedy completed");
    for oid in &other_ids {
        let other_pos = completion_order
            .iter()
            .position(|id| id == oid)
            .expect("other completed");
        assert!(
            other_pos < greedy_pos,
            "other session {oid} (pos {other_pos}) was starved behind greedy (pos {greedy_pos}): {completion_order:?}"
        );
    }

    assert_eq!(llm.max_concurrent(), 1);
    cli.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

#[tokio::test]
async fn reserved_llm_slot_stays_usable_when_shared_slots_are_full() {
    let shared_gate = Gate::new();
    let llm = FakeLlm::start({
        let shared_gate = shared_gate.clone();
        Arc::new(move |req: &ChatRequest| {
            let text = req.last_user_text().unwrap_or("");
            if text.starts_with("normal-") {
                Reply::text(format!("ok:{text}")).gate(shared_gate.clone())
            } else {
                Reply::text(format!("urgent:{text}"))
            }
        })
    })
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
    agents: [normal, incident]

limits:
  llm:
    concurrency: 3
    reserve:
      incident: 1

agents:
  normal:
    model: main
    prompt: prompt.md
  incident:
    model: main
    prompt: prompt.md
"#,
        llm_url = llm.base_url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe("sub", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    // Fill all 2 shared slots with `normal` runs, plus a 3rd `normal` run that must wait.
    let mut normal_ids = Vec::new();
    for i in 1..=3 {
        let rid = cli
            .start_run(json!({
                "agent": "normal",
                "session": format!("s-norm-{i}"),
                "request_id": format!("req-norm-{i}"),
                "input": [{ "type": "text", "text": format!("normal-{i}") }],
            }))
            .await["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        normal_ids.push(rid);
    }

    // Wait until both shared LLM slots are occupied by `normal`.
    wait_until(DEFAULT_TIMEOUT, "2 normal runs in LLM", || async {
        (llm.requests().len() == 2).then_some(())
    })
    .await;
    assert_eq!(llm.max_concurrent(), 2);

    // Start an `incident` run: it MUST use its reserved slot and complete immediately
    // while `normal` runs are still blocked at `shared_gate`!
    let incident_id = cli
        .start_run(json!({
            "agent": "incident",
            "session": "s-inc-1",
            "request_id": "req-inc-1",
            "input": [{ "type": "text", "text": "page-oncall" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let inc_done = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(incident_id.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(
        inc_done["data"]["text"].as_str(),
        Some("urgent:page-oncall")
    );

    // The 3rd normal run still hasn't touched the LLM (only 2 normal + 1 incident = 3).
    assert_eq!(
        llm.requests().len(),
        3,
        "3rd normal run must not steal incident's reserved slot"
    );

    // Release shared_gate and confirm all 3 normal runs complete.
    shared_gate.open();
    let mut normal_done: HashSet<String> = HashSet::new();
    while normal_done.len() < 3 {
        let ev = cli.next_event(DEFAULT_TIMEOUT).await;
        if ev["type"].as_str() == Some("run.completed") {
            let rid = ev["run_id"].as_str().unwrap().to_owned();
            if normal_ids.contains(&rid) {
                normal_done.insert(rid);
            }
        }
    }

    assert!(llm.max_concurrent() <= 3);
    cli.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 4. 50 runs under way, SIGKILL, restart:
//    all finish, unsafe tools at most once each, one terminal event per run
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fifty_runs_sigkill_and_restart_all_finish_with_unsafe_tools_at_most_once() {
    const NUM_RUNS: usize = 50;
    const TOOL_LIMIT: usize = 6;

    let tool_gate = Gate::new();
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "unsafe_op",
        json!({
            "type": "object",
            "properties": { "item": { "type": "string" } },
            "required": ["item"]
        }),
    )
    .gate(tool_gate.clone())
    .handler(|args| async move {
        let item = args.get("item").and_then(Value::as_str).unwrap_or("");
        Ok(format!("applied:{item}"))
    })
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let text = req.last_user_text().unwrap_or("");
        let results = req.tool_results();
        if results.is_empty() {
            Reply::tool("demo__unsafe_op", json!({ "item": text }))
        } else {
            Reply::text(format!("finished:{text}:{}", results[0].text))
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

limits:
  llm:
    concurrency: 8
  queue:
    max: 100
  tools:
    demo:
      concurrency: {TOOL_LIMIT}

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.unsafe_op:
        replay: unsafe
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;

    let mut run_ids = Vec::with_capacity(NUM_RUNS);
    for i in 0..NUM_RUNS {
        let res = cli
            .start_run(json!({
                "agent": "assistant",
                "session": format!("s-50-{i:02}"),
                "request_id": format!("req-50-{i:02}"),
                "input": [{ "type": "text", "text": format!("item-{i:02}") }],
            }))
            .await;
        run_ids.push(res["run_id"].as_str().expect("run_id").to_owned());
    }

    // Wait until multiple unsafe_op calls are actively held at the tool gate
    // (with remaining runs in LLM and queued).
    timeout(DEFAULT_TIMEOUT, tool_gate.reached())
        .await
        .expect("unsafe_op gate should be reached");
    // Every run has asked the model, so all of them want the tool by now. The
    // gate holds the calls: only the limit keeps the others out.
    wait_until(DEFAULT_TIMEOUT, "all runs past the model", || async {
        (llm.requests().len() == NUM_RUNS && mcp.calls_of("unsafe_op").len() >= TOOL_LIMIT)
            .then_some(())
    })
    .await;
    assert_eq!(mcp.calls_of("unsafe_op").len(), TOOL_LIMIT);

    // SIGKILL core mid-flight!
    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();

    // Open gate and restart core.
    tool_gate.open();
    core.restart().await;

    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "replay-50",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*"] },
        }),
    )
    .await;

    let mut completed: HashSet<String> = HashSet::new();
    timeout(Duration::from_secs(60), async {
        while completed.len() < NUM_RUNS {
            let ev = cli2.next_event(Duration::from_secs(30)).await;
            if ev["type"].as_str() == Some("run.completed") {
                completed.insert(ev["run_id"].as_str().unwrap().to_owned());
            }
        }
    })
    .await
    .expect("all 50 runs should finish after SIGKILL and restart");

    assert_eq!(completed.len(), NUM_RUNS);
    for rid in &run_ids {
        assert!(completed.contains(rid), "run {rid} did not complete");
    }

    cli2.close();
    let status2 = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status2.code(), Some(0));

    // Verify unsafe_op ran at most once per run_id and per call_id.
    let calls = mcp.calls_of("unsafe_op");
    let mut count_by_run: HashMap<String, usize> = HashMap::new();
    let mut count_by_call: HashMap<String, usize> = HashMap::new();
    for exec in &calls {
        let rid = exec.run_id.clone().expect("exec has weftline/run_id");
        let cid = exec.call_id.clone().expect("exec has weftline/call_id");
        *count_by_run.entry(rid).or_insert(0) += 1;
        *count_by_call.entry(cid).or_insert(0) += 1;
    }
    for (rid, count) in &count_by_run {
        assert!(
            *count <= 1,
            "unsafe_op ran {count} times for run {rid} (must be <= 1)"
        );
    }
    for (cid, count) in &count_by_call {
        assert!(
            *count <= 1,
            "unsafe_op ran {count} times for call_id {cid} (must be <= 1)"
        );
    }

    // Verify exactly one terminal event per run and legal event order in DB.
    let all_events = read_all_events(core.db_path()).await;
    let mut by_run: HashMap<String, Vec<common::DbEvent>> = HashMap::new();
    for ev in all_events {
        if let Some(run_id) = ev.run_id.clone() {
            by_run.entry(run_id).or_default().push(ev);
        }
    }
    assert_eq!(by_run.len(), NUM_RUNS);
    for rid in &run_ids {
        let evs = by_run.get(rid).expect("events for run");
        assert_legal_run_event_order(evs);
    }
}
