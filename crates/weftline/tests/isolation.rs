mod common;

use std::sync::Arc;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use testkit::{ChatRequest, FakeLlm, FakeMcp, Reply};

use common::{CoreHarness, DEFAULT_TIMEOUT, PluginClient, RawPluginClient};

const TOK_A: &str = "tok-iso-plugin-a-secret-990011";
const TOK_B: &str = "tok-iso-plugin-b-secret-990022";
const TOK_C: &str = "tok-iso-plugin-c-secret-990033";
const TOK_HOOK1: &str = "tok-iso-hook1-secret-990044";
const TOK_HOOK2: &str = "tok-iso-hook2-secret-990055";
const API_KEY: &str = "sk-iso-super-secret-api-key-778899";

// ---------------------------------------------------------------------------
// 1. Cross-plugin ID isolation (WS + HTTP) & byte-for-byte identical errors
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cross_plugin_ids_return_identical_not_found_or_own_object_and_never_affect_owner() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "act",
        json!({
            "type": "object",
            "properties": { "what": { "type": "string" } },
            "required": ["what"]
        }),
    )
    .text("acted-ok")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let last = req.last_user_text().unwrap_or("");
        if last == "need-approval" && req.tool_results().is_empty() {
            Reply::tool("demo__act", json!({ "what": "deploy" }))
        } else if !req.tool_results().is_empty() {
            Reply::text(format!("tool-done:{}", req.tool_results()[0].text))
        } else {
            let history_len = req.messages.iter().filter(|m| m.is_user()).count();
            Reply::text(format!("echo:{last}:users={history_len}"))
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
  plugin_a:
    token: "{TOK_A}"
    allow: [trigger, subscribe, "hook:tool.before"]
    agents: [assistant, a_only]
  plugin_b:
    token: "{TOK_B}"
    allow: [trigger, subscribe, "hook:tool.before"]
    agents: [assistant]

tools:
  demo:
    url: "{mcp_url}"

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      demo.act:
        replay: unsafe
    hooks:
      - plugin: plugin_a
        point: tool.before
        mode: gate
        match: [demo.act]
        timeout: 5s
        on_failure: block
  a_only:
    model: main
    prompt: prompt.md
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut a = PluginClient::connect(&core.ws_url(), TOK_A).await;
    a.initialize(&["tool.before"]).await;
    a.subscribe(
        "shared-sub-name",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    let mut b = PluginClient::connect(&core.ws_url(), TOK_B).await;
    b.initialize(&[]).await;

    // A completes one run on session "alpha-sess" so it has history.
    let a_hist_run = a
        .start_run(json!({
            "agent": "assistant",
            "session": "alpha-sess",
            "request_id": "shared-req-id",
            "input": [{ "type": "text", "text": "remember-this-a" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    a.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(a_hist_run.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    // A starts a second run on another session that suspends on a gate hook.
    let a_susp_run = a
        .start_run(json!({
            "agent": "assistant",
            "session": "alpha-susp",
            "request_id": "a-susp-req",
            "input": [{ "type": "text", "text": "need-approval" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let hook = a.next_hook(DEFAULT_TIMEOUT).await;
    let a_hook_id = hook.hook_id().to_owned();
    let expires_at = (Utc::now() + ChronoDuration::minutes(10)).to_rfc3339();
    hook.reply(json!({ "action": "suspend", "expires_at": expires_at }));

    a.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(a_susp_run.as_str())
            && ev["type"].as_str() == Some("run.suspended")
    })
    .await;

    // --- B tries every method with A's IDs vs nonexistent IDs ---

    // 1. run.get
    let err_get_a = b
        .request("run.get", json!({ "run_id": a_susp_run }))
        .await
        .expect_err("B must not get A's run");
    let err_get_none = b
        .request(
            "run.get",
            json!({ "run_id": "run_00000000000000000000000000" }),
        )
        .await
        .expect_err("nonexistent run must fail");
    assert_eq!(err_get_a["data"]["code"].as_str(), Some("not_found"));
    assert_eq!(
        serde_json::to_string(&err_get_a).unwrap(),
        serde_json::to_string(&err_get_none).unwrap(),
        "run.get error for A's run must be byte-for-byte identical to nonexistent run"
    );

    // 2. run.cancel
    let err_cancel_a = b
        .request("run.cancel", json!({ "run_id": a_susp_run }))
        .await
        .expect_err("B must not cancel A's run");
    let err_cancel_none = b
        .request(
            "run.cancel",
            json!({ "run_id": "run_00000000000000000000000000" }),
        )
        .await
        .expect_err("nonexistent run cancel must fail");
    assert_eq!(err_cancel_a["data"]["code"].as_str(), Some("not_found"));
    assert_eq!(
        serde_json::to_string(&err_cancel_a).unwrap(),
        serde_json::to_string(&err_cancel_none).unwrap(),
        "run.cancel error for A's run must be byte-for-byte identical to nonexistent run"
    );

    // 3. hook.resolve
    let err_hook_a = b
        .request(
            "hook.resolve",
            json!({ "hook_id": a_hook_id, "action": "continue" }),
        )
        .await
        .expect_err("B must not resolve A's hook");
    let err_hook_none = b
        .request(
            "hook.resolve",
            json!({ "hook_id": "hook_00000000000000000000000000", "action": "continue" }),
        )
        .await
        .expect_err("nonexistent hook resolve must fail");
    assert_eq!(err_hook_a["data"]["code"].as_str(), Some("not_found"));
    assert_eq!(
        serde_json::to_string(&err_hook_a).unwrap(),
        serde_json::to_string(&err_hook_none).unwrap(),
        "hook.resolve error for A's hook must be byte-for-byte identical to nonexistent hook"
    );

    // 4. events.ack with A's subscription name
    let err_ack_a = b
        .request(
            "events.ack",
            json!({ "name": "shared-sub-name", "cursor": 1 }),
        )
        .await
        .expect_err("B must not ack A's subscription");
    let err_ack_none = b
        .request(
            "events.ack",
            json!({ "name": "no-such-subscription", "cursor": 1 }),
        )
        .await
        .expect_err("nonexistent subscription ack must fail");
    assert_eq!(err_ack_a["data"]["code"].as_str(), Some("not_found"));
    assert_eq!(
        serde_json::to_string(&err_ack_a)
            .unwrap()
            .replace("shared-sub-name", "<NAME>"),
        serde_json::to_string(&err_ack_none)
            .unwrap()
            .replace("no-such-subscription", "<NAME>"),
        "events.ack error for A's sub must be identical to nonexistent sub (modulo echoed name)"
    );

    // 5. events.unsubscribe with A's subscription name
    let err_unsub_a = b
        .request("events.unsubscribe", json!({ "name": "shared-sub-name" }))
        .await
        .expect_err("B must not unsubscribe A's subscription");
    let err_unsub_none = b
        .request(
            "events.unsubscribe",
            json!({ "name": "no-such-subscription" }),
        )
        .await
        .expect_err("nonexistent unsubscribe must fail");
    assert_eq!(err_unsub_a["data"]["code"].as_str(), Some("not_found"));
    assert_eq!(
        serde_json::to_string(&err_unsub_a)
            .unwrap()
            .replace("shared-sub-name", "<NAME>"),
        serde_json::to_string(&err_unsub_none)
            .unwrap()
            .replace("no-such-subscription", "<NAME>"),
        "events.unsubscribe error for A's sub must be identical to nonexistent sub (modulo echoed name)"
    );

    // 6. events.subscribe with A's subscription name creates B's own separate subscription
    //    (even with a different filter; does not conflict with or supersede A).
    b.subscribe(
        "shared-sub-name",
        json!({ "origin": "self", "types": ["run.completed"] }),
    )
    .await;

    // 7. session.reset with A's session name before B has created its own returns
    //    byte-for-byte identical `not_found` as a nonexistent session.
    let err_reset_a = b
        .request("session.reset", json!({ "session": "alpha-sess" }))
        .await
        .expect_err("B must not reset A's session");
    let err_reset_none = b
        .request("session.reset", json!({ "session": "no-such-session" }))
        .await
        .expect_err("nonexistent session reset must fail");
    assert_eq!(err_reset_a["data"]["code"].as_str(), Some("not_found"));
    assert_eq!(
        serde_json::to_string(&err_reset_a).unwrap(),
        serde_json::to_string(&err_reset_none).unwrap(),
        "session.reset error for A's session must be byte-for-byte identical to nonexistent session"
    );
    let err_reset_susp = b
        .request("session.reset", json!({ "session": "alpha-susp" }))
        .await
        .expect_err("B must not reset A's suspended session");
    assert_eq!(
        serde_json::to_string(&err_reset_susp).unwrap(),
        serde_json::to_string(&err_reset_none).unwrap(),
        "session.reset error for A's suspended session must not reveal it is busy"
    );

    // 8. run.start over HTTP (POST /v1/runs) using A's session name AND A's request_id:
    //    creates B's own separate run (201, duplicate: false).
    let http = reqwest::Client::new();
    let http_resp = http
        .post(core.http_url("/v1/runs"))
        .bearer_auth(TOK_B)
        .json(&json!({
            "agent": "assistant",
            "session": "alpha-sess",
            "request_id": "shared-req-id",
            "input": [{ "type": "text", "text": "b-http-run" }],
        }))
        .send()
        .await
        .expect("POST /v1/runs");
    assert_eq!(http_resp.status(), reqwest::StatusCode::CREATED);
    let b_http_json: Value = http_resp.json().await.expect("parse json");
    assert_eq!(b_http_json["duplicate"], Value::Bool(false));
    let b_http_run_id = b_http_json["run_id"].as_str().unwrap().to_owned();
    assert_ne!(b_http_run_id, a_hist_run);

    // Wait for B's HTTP run to complete on B's own subscription.
    b.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(b_http_run_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    // Now that B owns its own "alpha-sess", B can reset it without affecting A's "alpha-sess".
    b.request_ok("session.reset", json!({ "session": "alpha-sess" }))
        .await;

    // Also verify HTTP POST /v1/runs returns byte-for-byte identical 404 not_found
    // for an agent B cannot access vs a nonexistent agent.
    let resp_a_only = http
        .post(core.http_url("/v1/runs"))
        .bearer_auth(TOK_B)
        .json(&json!({
            "agent": "a_only",
            "session": "s-forbid",
            "request_id": "req-forbid",
            "input": [{ "type": "text", "text": "nope" }],
        }))
        .send()
        .await
        .expect("POST a_only agent");
    assert_eq!(resp_a_only.status(), reqwest::StatusCode::NOT_FOUND);
    let body_a_only = resp_a_only.text().await.expect("a_only body");

    let resp_not_found = http
        .post(core.http_url("/v1/runs"))
        .bearer_auth(TOK_B)
        .json(&json!({
            "agent": "no_such_agent",
            "session": "s-nf",
            "request_id": "req-nf",
            "input": [{ "type": "text", "text": "nope" }],
        }))
        .send()
        .await
        .expect("POST nonexistent agent");
    assert_eq!(resp_not_found.status(), reqwest::StatusCode::NOT_FOUND);
    let body_not_found = resp_not_found.text().await.expect("not_found body");
    assert_eq!(
        body_a_only.replace("a_only", "<AGENT>"),
        body_not_found.replace("no_such_agent", "<AGENT>"),
        "HTTP 404 body for unauthorized agent must be identical to nonexistent agent (modulo echoed name)"
    );

    // --- Verify NOTHING of A changed ---

    // A's suspended run is still suspended and A can resolve its hook and complete it!
    let a_status = a
        .request_ok("run.get", json!({ "run_id": a_susp_run }))
        .await;
    assert_eq!(a_status["status"].as_str(), Some("suspended"));

    a.request_ok(
        "hook.resolve",
        json!({ "hook_id": a_hook_id, "action": "continue", "by": "ops:a" }),
    )
    .await;
    let a_susp_done = a
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(a_susp_run.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(
        a_susp_done["data"]["text"].as_str(),
        Some("tool-done:acted-ok")
    );

    // A's "alpha-sess" history was NOT reset by B's session.reset!
    let a_follow = a
        .start_run(json!({
            "agent": "assistant",
            "session": "alpha-sess",
            "request_id": "a-follow-req",
            "input": [{ "type": "text", "text": "still-remember" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let a_follow_done = a
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(a_follow.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(
        a_follow_done["data"]["text"].as_str(),
        Some("echo:still-remember:users=2"),
        "A's session history must still have 2 user turns (untouched by B)"
    );

    a.close();
    b.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 2. Same session name in two plugins: separate histories in LLM requests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn same_session_name_in_two_plugins_keeps_separate_llm_histories() {
    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let text = req.last_user_text().unwrap_or("");
        Reply::text(format!("ack:{text}"))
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
  plugin_a:
    token: "{TOK_A}"
    allow: [trigger, subscribe]
    agents: [assistant]
  plugin_b:
    token: "{TOK_B}"
    allow: [trigger, subscribe]
    agents: [assistant]

agents:
  assistant:
    model: main
    prompt: prompt.md
"#,
        llm_url = llm.base_url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut a = PluginClient::connect(&core.ws_url(), TOK_A).await;
    a.initialize(&[]).await;
    a.subscribe("s", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    let mut b = PluginClient::connect(&core.ws_url(), TOK_B).await;
    b.initialize(&[]).await;
    b.subscribe("s", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    // Turn 1 on A and B using the exact same session name.
    let ra1 = a
        .start_run(json!({
            "agent": "assistant",
            "session": "shared-room",
            "request_id": "a-1",
            "input": [{ "type": "text", "text": "ALPHA_SECRET_TURN_1" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let rb1 = b
        .start_run(json!({
            "agent": "assistant",
            "session": "shared-room",
            "request_id": "b-1",
            "input": [{ "type": "text", "text": "BETA_SECRET_TURN_1" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    a.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(ra1.as_str()) && ev["type"].as_str() == Some("run.completed")
    })
    .await;
    b.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(rb1.as_str()) && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    // Turn 2 on A and B.
    let ra2 = a
        .start_run(json!({
            "agent": "assistant",
            "session": "shared-room",
            "request_id": "a-2",
            "input": [{ "type": "text", "text": "ALPHA_TURN_2" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let rb2 = b
        .start_run(json!({
            "agent": "assistant",
            "session": "shared-room",
            "request_id": "b-2",
            "input": [{ "type": "text", "text": "BETA_TURN_2" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    a.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(ra2.as_str()) && ev["type"].as_str() == Some("run.completed")
    })
    .await;
    b.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(rb2.as_str()) && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    let reqs = llm.requests();
    let a2_req = reqs
        .iter()
        .find(|r| r.last_user_text() == Some("ALPHA_TURN_2"))
        .expect("LLM request for ALPHA_TURN_2");
    let b2_req = reqs
        .iter()
        .find(|r| r.last_user_text() == Some("BETA_TURN_2"))
        .expect("LLM request for BETA_TURN_2");

    let a2_all_text: String = a2_req
        .messages
        .iter()
        .filter_map(|m| m.content.as_deref())
        .collect::<Vec<_>>()
        .join("\n");
    let b2_all_text: String = b2_req
        .messages
        .iter()
        .filter_map(|m| m.content.as_deref())
        .collect::<Vec<_>>()
        .join("\n");

    assert!(a2_all_text.contains("ALPHA_SECRET_TURN_1"));
    assert!(
        !a2_all_text.contains("BETA_SECRET_TURN_1"),
        "Plugin A's LLM history leaked Plugin B's session!"
    );
    assert!(b2_all_text.contains("BETA_SECRET_TURN_1"));
    assert!(
        !b2_all_text.contains("ALPHA_SECRET_TURN_1"),
        "Plugin B's LLM history leaked Plugin A's session!"
    );

    a.close();
    b.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 3. Event isolation & redaction in raw frames (including deltas)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn events_hidden_without_observe_and_redacted_in_raw_frames_with_observe() {
    const MARKER_META: &str = "MARKER_META_SECRET_8811";
    const MARKER_CTX: &str = "MARKER_CTX_SECRET_8822";
    const MARKER_BIND_FIXED: &str = "MARKER_BIND_FIXED_8833";
    const MARKER_INJECT_INSTR: &str = "MARKER_INJECT_INSTR_8844";
    const MARKER_INJECT_BG: &str = "MARKER_INJECT_BG_8855";
    const MARKER_INJECT_ARG: &str = "MARKER_INJECT_ARG_8866";

    let mcp = FakeMcp::start().await;
    mcp.tool(
        "deploy",
        json!({
            "type": "object",
            "properties": {
                "service": { "type": "string" },
                "user_id": { "type": "string" },
                "region": { "type": "string" }
            },
            "required": ["service", "user_id", "region"]
        }),
    )
    .text("deployed-clean")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let is_run_a = req.messages.iter().any(|m| {
            m.is_user()
                && m.content
                    .as_deref()
                    .is_some_and(|c| c.contains("trigger-run-a"))
        });
        if is_run_a && req.tool_results().is_empty() {
            Reply::tool("demo__deploy", json!({ "service": "payments" }))
        } else if is_run_a {
            Reply::text("Public streaming answer for observers")
        } else {
            Reply::text("sentinel-reply")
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
  plugin_a:
    token: "{TOK_A}"
    allow: [trigger, subscribe]
    agents: [assistant]
  plugin_b:
    token: "{TOK_B}"
    allow: [subscribe]
    agents: []
    observe: [assistant]
  plugin_c:
    token: "{TOK_C}"
    allow: [trigger, subscribe]
    agents: [assistant]
  injector:
    token: "{TOK_HOOK1}"
    allow: ["hook:run.before", "hook:tool.before"]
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
        replay: safe
        bind:
          user_id: plugin_a.user_id
          region: {{ value: "{MARKER_BIND_FIXED}" }}
    hooks:
      - plugin: injector
        point: run.before
        mode: mutate
        timeout: 5s
        on_failure: block
      - plugin: injector
        point: tool.before
        mode: mutate
        timeout: 5s
        on_failure: block
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut injector = PluginClient::connect(&core.ws_url(), TOK_HOOK1).await;
    injector.initialize(&["run.before", "tool.before"]).await;
    let injector_task = tokio::spawn(async move {
        while let Some(hook) = injector.try_next_hook(Duration::from_secs(15)).await {
            if hook.params["point"] == "tool.before" {
                hook.reply(json!({
                    "action": "modify",
                    "data": {
                        "arguments": { "service": "payments", "note": MARKER_INJECT_ARG }
                    }
                }));
                continue;
            }
            hook.reply(json!({
                "action": "modify",
                "data": {
                    "instructions": [{ "name": "soul", "text": MARKER_INJECT_INSTR }],
                    "background": [{ "name": "mem", "text": MARKER_INJECT_BG }]
                }
            }));
        }
    });

    // B has `observe: [assistant]` and captures raw frames.
    let mut b_obs = RawPluginClient::connect(&core.ws_url(), TOK_B).await;
    b_obs.initialize(&[]).await;
    b_obs
        .subscribe(
            "obs",
            json!({ "origin": "any", "types": ["run.*", "message.*", "tool.*"] }),
        )
        .await;

    // C does NOT have `observe`, subscribes with origin: "any".
    let mut c_no_obs = PluginClient::connect(&core.ws_url(), TOK_C).await;
    c_no_obs.initialize(&[]).await;
    c_no_obs
        .subscribe(
            "no-obs",
            json!({ "origin": "any", "types": ["run.*", "message.*", "tool.*"] }),
        )
        .await;

    // A triggers a full run with all markers.
    let mut a = PluginClient::connect(&core.ws_url(), TOK_A).await;
    a.initialize(&[]).await;
    let a_run_id = a
        .start_run(json!({
            "agent": "assistant",
            "session": "s-iso-events",
            "request_id": "req-iso-events-a",
            "input": [{ "type": "text", "text": "trigger-run-a" }],
            "context": { "user_id": MARKER_CTX },
            "metadata": { "secret_tag": MARKER_META },
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // B should observe A's deltas, tool events, and run.completed.
    let mut saw_delta = false;
    let mut saw_tool_started = false;
    let mut saw_tool_completed = false;
    loop {
        let ev = b_obs
            .next_event_matching(DEFAULT_TIMEOUT, |ev| {
                ev["run_id"].as_str() == Some(a_run_id.as_str())
            })
            .await;
        match ev["type"].as_str() {
            Some("message.delta") => saw_delta = true,
            Some("tool.started") => {
                saw_tool_started = true;
                assert_eq!(ev["data"]["arguments"], json!({ "service": "payments" }));
            }
            Some("tool.completed") => saw_tool_completed = true,
            Some("run.completed") => break,
            _ => {}
        }
    }
    assert!(saw_delta, "observer B should have received message.delta");
    assert!(
        saw_tool_started && saw_tool_completed,
        "observer B should have received tool.started and tool.completed"
    );

    // The tool itself did get what the hook added.
    let executed = mcp.calls_of("deploy");
    assert_eq!(
        executed[0].arguments.get("note"),
        Some(&json!(MARKER_INJECT_ARG))
    );

    // Search EVERY raw WS frame received by B for all secret markers.
    let raw_frames = b_obs.raw_frames();
    assert!(!raw_frames.is_empty());
    let markers = [
        ("metadata", MARKER_META),
        ("context", MARKER_CTX),
        ("bind_fixed", MARKER_BIND_FIXED),
        ("inject_instructions", MARKER_INJECT_INSTR),
        ("inject_background", MARKER_INJECT_BG),
        ("inject_argument", MARKER_INJECT_ARG),
    ];
    for frame in &raw_frames {
        for (label, marker) in &markers {
            assert!(
                !frame.contains(marker),
                "observer B raw frame leaked {label} (`{marker}`):\n{frame}"
            );
        }
    }

    // Now C triggers its own sentinel run; every event C receives must belong ONLY to C's run,
    // proving C received ZERO events of A's run (without relying on a sleep!).
    let c_run_id = c_no_obs
        .start_run(json!({
            "agent": "assistant",
            "session": "s-c-sentinel",
            "request_id": "req-c-sentinel",
            "input": [{ "type": "text", "text": "sentinel" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    loop {
        let ev = c_no_obs.next_event(DEFAULT_TIMEOUT).await;
        let rid = ev["run_id"].as_str().unwrap_or("");
        assert_ne!(
            rid, a_run_id,
            "Plugin C without `observe` received an event from Plugin A: {ev}"
        );
        if rid == c_run_id && ev["type"].as_str() == Some("run.completed") {
            break;
        }
    }

    injector_task.abort();
    a.close();
    b_obs.close();
    c_no_obs.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 4. `bind` security: model spoof, omit, wrong types, mutate hook, cross-ns context, missing ctx
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bind_enforces_values_hides_schema_blocks_mutate_and_fails_missing_context() {
    let mcp = FakeMcp::start().await;
    mcp.tool(
        "deploy",
        json!({
            "type": "object",
            "properties": {
                "service": { "type": "string" },
                "user_id": { "type": "string" },
                "region": { "type": "string" },
                "secret_omit": { "type": "string" }
            },
            "required": ["service", "user_id", "region"]
        }),
    )
    .handler(|args| async move { Ok(serde_json::to_string(&args).unwrap()) })
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let results = req.tool_results();
        if results.is_empty() {
            // Model tries to spoof bound key, send wrong type for fixed bound key,
            // and supply an omitted key.
            Reply::tool(
                "demo__deploy",
                json!({
                    "service": "billing",
                    "user_id": "spoofed-by-model",
                    "region": 99999,
                    "secret_omit": "model-tried-to-set-omitted"
                }),
            )
        } else {
            Reply::text(format!("Result: {}", results[0].text))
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
  plugin_a:
    token: "{TOK_A}"
    allow: [trigger, subscribe]
    agents: [assistant]
  mutator:
    token: "{TOK_HOOK1}"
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
      demo.deploy:
        replay: safe
        bind:
          user_id: plugin_a.user_id
          region: {{ value: "tw-east" }}
          secret_omit: {{ omit: true }}
    hooks:
      - plugin: mutator
        point: tool.before
        mode: mutate
        match: [demo.deploy]
        timeout: 5s
        on_failure: continue
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    // Mutate hook tries to overwrite bound key `user_id` and omitted key `secret_omit`.
    let mut mutator = PluginClient::connect(&core.ws_url(), TOK_HOOK1).await;
    mutator.initialize(&["tool.before"]).await;
    let mutator_task = tokio::spawn(async move {
        while let Some(hook) = mutator.try_next_hook(Duration::from_secs(15)).await {
            hook.reply(json!({
                "action": "modify",
                "data": {
                    "arguments": {
                        "service": "billing",
                        "user_id": "hijacked-by-mutate-hook",
                        "region": "hijacked-region",
                        "secret_omit": "hijacked-omit"
                    }
                }
            }));
        }
    });

    let mut a = PluginClient::connect(&core.ws_url(), TOK_A).await;
    a.initialize(&[]).await;
    a.subscribe(
        "s",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    // Case 1: Normal context provided -> model & mutate hook spoofs are defeated.
    let run1 = a
        .start_run(json!({
            "agent": "assistant",
            "session": "s-bind-1",
            "request_id": "req-bind-1",
            "input": [{ "type": "text", "text": "deploy billing" }],
            "context": { "user_id": "real-alice" },
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    a.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run1.as_str()) && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    // Verify schema offered to model hides bound and omitted keys.
    let llm_reqs = llm.requests();
    let offered = llm_reqs[0].offered_tools();
    assert_eq!(offered.len(), 1);
    let props = offered[0].parameters["properties"]
        .as_object()
        .expect("properties");
    assert!(props.contains_key("service"));
    assert!(
        !props.contains_key("user_id"),
        "bound user_id must be hidden"
    );
    assert!(!props.contains_key("region"), "bound region must be hidden");
    assert!(
        !props.contains_key("secret_omit"),
        "omitted key must be hidden"
    );

    // Verify tool received the configured bound values, not model's or mutator's.
    let calls = mcp.calls_of("deploy");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].arguments.get("service"), Some(&json!("billing")));
    assert_eq!(
        calls[0].arguments.get("user_id"),
        Some(&json!("real-alice"))
    );
    assert_eq!(calls[0].arguments.get("region"), Some(&json!("tw-east")));
    assert!(!calls[0].arguments.contains_key("secret_omit"));

    // Case 2: Trigger attempts to put another plugin's namespace in `context`
    // (e.g. "other.user_id" or "core.run_id") -> must be rejected as `invalid`.
    let ns_err = a
        .request(
            "run.start",
            json!({
                "agent": "assistant",
                "session": "s-bind-ns",
                "request_id": "req-bind-ns",
                "input": [{ "type": "text", "text": "spoof ns" }],
                "context": { "other.user_id": "spoofed", "user_id": "real-alice" },
            }),
        )
        .await
        .expect_err("dotted context key attempting another namespace must be rejected");
    assert_eq!(ns_err["data"]["code"].as_str(), Some("invalid"));

    // Case 3: Missing required bound context key -> fails tool call without executing
    // and without asking the model for it.
    let run_missing = a
        .start_run(json!({
            "agent": "assistant",
            "session": "s-bind-missing",
            "request_id": "req-bind-missing",
            "input": [{ "type": "text", "text": "deploy without ctx" }],
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let tool_err = a
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_missing.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(tool_err["data"]["outcome"].as_str(), Some("error"));

    a.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_missing.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    // Tool was still only executed once (from Case 1), NOT for the missing-context call.
    assert_eq!(
        mcp.calls_of("deploy").len(),
        1,
        "tool must not execute when bound context key is missing"
    );

    mutator_task.abort();
    a.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 5. Hook context visibility, with and without the `context` setting
// ---------------------------------------------------------------------------

#[tokio::test]
async fn hook_context_visibility_respects_context_allowlist_and_own_namespace() {
    let llm = FakeLlm::start(Arc::new(|_req: &ChatRequest| Reply::text("ok"))).await;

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
  plugin_a:
    token: "{TOK_A}"
    allow: [trigger, subscribe, "hook:run.before"]
    agents: [assistant]
  hook_blind:
    token: "{TOK_HOOK1}"
    allow: ["hook:run.before"]
    agents: []
  hook_scoped:
    token: "{TOK_HOOK2}"
    allow: ["hook:run.before"]
    agents: []
    context: [plugin_a.user_id]

agents:
  assistant:
    model: main
    prompt: prompt.md
    hooks:
      - plugin: hook_blind
        point: run.before
        mode: gate
        timeout: 5s
        on_failure: block
      - plugin: hook_scoped
        point: run.before
        mode: gate
        timeout: 5s
        on_failure: block
      - plugin: plugin_a
        point: run.before
        mode: gate
        timeout: 5s
        on_failure: block
"#,
        llm_url = llm.base_url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.start().await;

    let mut blind = PluginClient::connect(&core.ws_url(), TOK_HOOK1).await;
    blind.initialize(&["run.before"]).await;

    let mut scoped = PluginClient::connect(&core.ws_url(), TOK_HOOK2).await;
    scoped.initialize(&["run.before"]).await;

    let mut a = PluginClient::connect(&core.ws_url(), TOK_A).await;
    a.initialize(&["run.before"]).await;
    a.subscribe("s", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    let run_id = a
        .start_run(json!({
            "agent": "assistant",
            "session": "s-hook-ctx",
            "request_id": "req-hook-ctx",
            "input": [{ "type": "text", "text": "hello" }],
            "context": {
                "user_id": "alice-42",
                "secret_token": "do-not-share"
            },
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1. hook_blind has no `context` setting -> must see empty `{}`.
    let h_blind = blind.next_hook(DEFAULT_TIMEOUT).await;
    assert_eq!(
        h_blind.params["context"],
        json!({}),
        "hook without `context` setting must not see another plugin's context"
    );
    h_blind.reply(json!({ "action": "continue" }));

    // 2. hook_scoped has `context: [plugin_a.user_id]` -> sees ONLY `plugin_a.user_id`.
    let h_scoped = scoped.next_hook(DEFAULT_TIMEOUT).await;
    assert_eq!(
        h_scoped.params["context"],
        json!({ "plugin_a.user_id": "alice-42" }),
        "hook with `context: [plugin_a.user_id]` must see only that key"
    );
    h_scoped.reply(json!({ "action": "continue" }));

    // 3. plugin_a's own hook (no `context` setting) -> sees its own namespace by default.
    let h_own = a.next_hook(DEFAULT_TIMEOUT).await;
    assert_eq!(
        h_own.params["context"],
        json!({
            "plugin_a.user_id": "alice-42",
            "plugin_a.secret_token": "do-not-share"
        }),
        "hook belonging to trigger plugin must see its own namespace"
    );
    h_own.reply(json!({ "action": "continue" }));

    a.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    blind.close();
    scoped.close();
    a.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));
}

// ---------------------------------------------------------------------------
// 6. No token, API key, or marker value in core's stderr with RUST_LOG=debug
// ---------------------------------------------------------------------------

#[tokio::test]
async fn debug_logs_never_leak_tokens_api_key_or_marker_values() {
    const BAD_TOKEN: &str = "tok-invalid-secret-probe-554433";
    const MARKER_META: &str = "DBG_META_SECRET_1101";
    const MARKER_CTX: &str = "DBG_CTX_SECRET_1102";
    const MARKER_BIND: &str = "DBG_BIND_SECRET_1103";
    const MARKER_INSTR: &str = "DBG_INSTR_SECRET_1104";
    const MARKER_BG: &str = "DBG_BG_SECRET_1105";

    let mcp = FakeMcp::start().await;
    mcp.tool(
        "deploy",
        json!({
            "type": "object",
            "properties": {
                "service": { "type": "string" },
                "user_id": { "type": "string" },
                "region": { "type": "string" }
            },
            "required": ["service", "user_id", "region"]
        }),
    )
    .text("ok")
    .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        if req.tool_results().is_empty() {
            Reply::tool("demo__deploy", json!({ "service": "web" }))
        } else {
            Reply::text("all done")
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
    api_key: "{API_KEY}"
    model: "fake-model"

plugins:
  plugin_a:
    token: "{TOK_A}"
    allow: [trigger, subscribe]
    agents: [assistant]
  hooker:
    token: "{TOK_HOOK1}"
    allow: ["hook:run.before", "hook:tool.before"]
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
        replay: safe
        bind:
          user_id: plugin_a.user_id
          region: {{ value: "{MARKER_BIND}" }}
    hooks:
      - plugin: hooker
        point: run.before
        mode: mutate
        timeout: 5s
        on_failure: block
      - plugin: hooker
        point: tool.before
        mode: gate
        match: [demo.deploy]
        timeout: 5s
        on_failure: block
"#,
        llm_url = llm.base_url(),
        mcp_url = mcp.url(),
    );

    let mut core = CoreHarness::new(&config, &[("prompt.md", "You are helpful.")]);
    core.set_env("RUST_LOG", "debug");
    core.start().await;

    // Exercise invalid token over HTTP (401).
    let http = reqwest::Client::new();
    let bad_resp = http
        .post(core.http_url("/v1/runs"))
        .bearer_auth(BAD_TOKEN)
        .json(&json!({
            "agent": "assistant",
            "session": "s-bad",
            "request_id": "r-bad",
            "input": [{ "type": "text", "text": "hi" }],
        }))
        .send()
        .await
        .expect("HTTP request with bad token");
    assert_eq!(bad_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Exercise full WS + hook + tool + subscribe flow.
    let mut hooker = PluginClient::connect(&core.ws_url(), TOK_HOOK1).await;
    hooker.initialize(&["run.before", "tool.before"]).await;

    let mut a = PluginClient::connect(&core.ws_url(), TOK_A).await;
    a.initialize(&[]).await;
    a.subscribe(
        "dbg-sub",
        json!({ "origin": "self", "types": ["run.*", "message.*", "tool.*"] }),
    )
    .await;

    let run_id = a
        .start_run(json!({
            "agent": "assistant",
            "session": "s-dbg",
            "request_id": "req-dbg-1",
            "input": [{ "type": "text", "text": "deploy web" }],
            "context": { "user_id": MARKER_CTX },
            "metadata": { "meta": MARKER_META },
        }))
        .await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let h1 = hooker.next_hook(DEFAULT_TIMEOUT).await;
    h1.reply(json!({
        "action": "modify",
        "data": {
            "instructions": [{ "name": "soul", "text": MARKER_INSTR }],
            "background": [{ "name": "mem", "text": MARKER_BG }]
        }
    }));

    let h2 = hooker.next_hook(DEFAULT_TIMEOUT).await;
    h2.reply(json!({ "action": "continue" }));

    a.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    a.close();
    hooker.close();
    let status = core.sigterm_and_wait(DEFAULT_TIMEOUT).await;
    assert_eq!(status.code(), Some(0));

    let stderr = core.stderr();
    assert!(!stderr.is_empty(), "expected debug logs on stderr");
    let secrets = [
        ("TOK_A", TOK_A),
        ("TOK_HOOK1", TOK_HOOK1),
        ("BAD_TOKEN", BAD_TOKEN),
        ("API_KEY", API_KEY),
        ("MARKER_META", MARKER_META),
        ("MARKER_CTX", MARKER_CTX),
        ("MARKER_BIND", MARKER_BIND),
        ("MARKER_INSTR", MARKER_INSTR),
        ("MARKER_BG", MARKER_BG),
    ];
    for (label, secret) in &secrets {
        assert!(
            !stderr.contains(secret),
            "core stderr with RUST_LOG=debug leaked {label} (`{secret}`)!\n--- stderr ---\n{stderr}"
        );
    }
}
