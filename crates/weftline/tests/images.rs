mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine as _;
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use testkit::{ChatRequest, FakeLlm, FakeMcp, Gate, Reply, ToolCall, ToolContent};
use tokio::time::timeout;

use common::{
    CoreHarness, DEFAULT_TIMEOUT, PluginClient, assert_killed_by_sigkill, read_all_events,
};

const CLI_TOKEN: &str = "tok-cli-images-0123456789abcdef";
const GATE_TOKEN: &str = "tok-gate-images-0123456789abcde";

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn png_bytes(tag: u8) -> Vec<u8> {
    vec![
        0x89,
        b'P',
        b'N',
        b'G',
        0x0D,
        0x0A,
        0x1A,
        0x0A,
        tag,
        tag.wrapping_add(1),
        0x42,
    ]
}

fn jpeg_bytes(tag: u8) -> Vec<u8> {
    vec![0xFF, 0xD8, 0xFF, 0xE0, tag, 0x99]
}

fn webp_bytes(tag: u8) -> Vec<u8> {
    let mut out = b"RIFF\x04\x00\x00\x00WEBP".to_vec();
    out.push(tag);
    out
}

fn empty_schema() -> Value {
    json!({ "type": "object", "properties": {} })
}

fn vision_config(llm_url: &str, mcp_url: &str, vision: bool, tool_timeout: &str) -> String {
    format!(
        r#"
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite
  cancel_grace: 200ms

models:
  main:
    base_url: "{llm_url}"
    model: "fake-vision-model"
    vision: {vision}

plugins:
  cli:
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]
  gate:
    token: "{GATE_TOKEN}"
    allow: ["hook:tool.before"]
    agents: []

tools:
  demo:
    url: "{mcp_url}"
    timeout: {tool_timeout}

agents:
  assistant:
    model: main
    prompt: prompt.md
    max_turns: 20
    tools:
      demo.shot_a:
        replay: safe
      demo.shot_b:
        replay: safe
      demo.bad_imgs:
        replay: safe
      demo.slow_op:
        replay: unsafe
      demo.blocked_op:
        replay: unsafe
    hooks:
      - plugin: gate
        point: tool.before
        mode: gate
        match: [demo.blocked_op]
        timeout: 5s
        on_failure: block
"#
    )
}

async fn count_stored_images(db_path: &std::path::Path) -> i64 {
    let opts = SqliteConnectOptions::new()
        .filename(db_path)
        .read_only(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .expect("open db");
    let row = sqlx::query("SELECT COUNT(*) AS n FROM tool_result_images")
        .fetch_one(&pool)
        .await
        .expect("count tool_result_images");
    let count: i64 = row.get("n");
    pool.close().await;
    count
}

#[tokio::test]
async fn real_http_request_images_order_multiple_tools_and_no_leak_in_events_or_logs() {
    let img_a1 = png_bytes(1);
    let img_a2 = jpeg_bytes(2);
    let img_b1 = webp_bytes(3);
    let b64_a1 = b64(&img_a1);
    let b64_a2 = b64(&img_a2);
    let b64_b1 = b64(&img_b1);

    let mcp = FakeMcp::start().await;
    mcp.tool("shot_a", empty_schema())
        .blocks(vec![
            ToolContent::text("from tool A"),
            ToolContent::image(&b64_a1, "image/png"),
            ToolContent::image(&b64_a2, "image/jpeg"),
        ])
        .register();
    mcp.tool("shot_b", empty_schema())
        .blocks(vec![
            ToolContent::text("from tool B"),
            ToolContent::image(&b64_b1, "image/webp"),
        ])
        .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        if req.tool_results().is_empty() {
            Reply::tools([
                ToolCall::new("demo__shot_a", json!({})),
                ToolCall::new("demo__shot_b", json!({})),
            ])
        } else {
            assert_eq!(req.tool_results().len(), 2);
            assert_eq!(req.images().len(), 3);
            Reply::text("Saw all 3 images.")
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &vision_config(llm.base_url(), mcp.url(), true, "5s"),
        &[("prompt.md", "You inspect images.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "events",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-multi",
            "request_id": "req-multi",
            "input": [{ "type": "text", "text": "Inspect both" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().unwrap().to_owned();

    let completed = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(
        completed["data"]["text"].as_str(),
        Some("Saw all 3 images.")
    );

    // Inspect the real raw HTTP JSON sent on turn 2.
    let raw_reqs = llm.raw_requests();
    assert_eq!(raw_reqs.len(), 2);
    let second = &raw_reqs[1];

    // `vision` is client-side only, never sent on the wire.
    assert!(second.get("vision").is_none());

    let msgs = second["messages"].as_array().expect("messages array");
    // [system, user, assistant(2 calls), tool(call_1), tool(call_2), user(images)]
    assert_eq!(msgs.len(), 6, "unexpected messages: {msgs:#?}");
    assert_eq!(msgs[0]["role"], "system");
    assert_eq!(msgs[1]["role"], "user");
    assert_eq!(msgs[2]["role"], "assistant");
    assert_eq!(msgs[3]["role"], "tool");
    assert_eq!(msgs[4]["role"], "tool");
    assert_eq!(msgs[5]["role"], "user");

    let call1_id = msgs[3]["tool_call_id"].as_str().unwrap();
    let call2_id = msgs[4]["tool_call_id"].as_str().unwrap();
    assert!(
        msgs[3]["content"].is_string(),
        "tool message must be text only"
    );
    assert!(
        msgs[4]["content"].is_string(),
        "tool message must be text only"
    );
    assert_eq!(
        msgs[3]["content"].as_str().unwrap(),
        "from tool A\n[image image/png]\n[image image/jpeg]"
    );
    assert_eq!(
        msgs[4]["content"].as_str().unwrap(),
        "from tool B\n[image image/webp]"
    );

    let parts = msgs[5]["content"]
        .as_array()
        .expect("image user message must have content array");
    assert_eq!(parts.len(), 4);
    assert_eq!(parts[0]["type"], "text");
    let preamble = parts[0]["text"].as_str().unwrap();
    assert!(
        preamble.contains(call1_id),
        "preamble missing call1: {preamble}"
    );
    assert!(
        preamble.contains(call2_id),
        "preamble missing call2: {preamble}"
    );

    let expected_urls = [
        format!("data:image/png;base64,{b64_a1}"),
        format!("data:image/jpeg;base64,{b64_a2}"),
        format!("data:image/webp;base64,{b64_b1}"),
    ];
    for (idx, expected_url) in expected_urls.iter().enumerate() {
        let part = &parts[idx + 1];
        assert_eq!(part["type"], "image_url");
        let img_obj = part["image_url"].as_object().unwrap();
        assert_eq!(
            img_obj.get("url").and_then(Value::as_str),
            Some(expected_url.as_str())
        );
        assert!(
            !img_obj.contains_key("detail"),
            "must not send detail field"
        );
    }

    // Events in SQLite never contain base64 image data.
    let db_events = read_all_events(core.db_path()).await;
    for ev in &db_events {
        let serialized = ev.data.to_string();
        assert!(
            !serialized.contains(&b64_a1),
            "event leaked img_a1: {serialized}"
        );
        assert!(
            !serialized.contains(&b64_a2),
            "event leaked img_a2: {serialized}"
        );
        assert!(
            !serialized.contains(&b64_b1),
            "event leaked img_b1: {serialized}"
        );
    }

    // Core stderr logs never contain base64 image data.
    let stderr = core.stderr();
    assert!(!stderr.contains(&b64_a1), "stderr leaked img_a1");
    assert!(!stderr.contains(&b64_a2), "stderr leaked img_a2");
    assert!(!stderr.contains(&b64_b1), "stderr leaked img_b1");
}

#[tokio::test]
async fn sigkill_after_tool_finished_restarted_core_sends_identical_messages() {
    let img_1 = png_bytes(11);
    let img_2 = jpeg_bytes(22);

    let mcp = FakeMcp::start().await;
    mcp.tool("shot_a", empty_schema())
        .blocks(vec![
            ToolContent::text("captured"),
            ToolContent::image(b64(&img_1), "image/png"),
            ToolContent::image(b64(&img_2), "image/jpeg"),
        ])
        .register();

    let second_llm_gate = Gate::new();
    let second_llm_calls = Arc::new(AtomicUsize::new(0));
    let llm = FakeLlm::start({
        let gate = second_llm_gate.clone();
        let calls = Arc::clone(&second_llm_calls);
        Arc::new(move |req: &ChatRequest| {
            if req.tool_results().is_empty() {
                Reply::tool("demo__shot_a", json!({}))
            } else {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Reply::text("before crash").gate(gate.clone())
                } else {
                    Reply::text("after restart")
                }
            }
        })
    })
    .await;

    let mut core = CoreHarness::new(
        &vision_config(llm.base_url(), mcp.url(), true, "5s"),
        &[("prompt.md", "You inspect images.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-kill-img",
            "request_id": "req-kill-img",
            "input": [{ "type": "text", "text": "Look" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().unwrap().to_owned();

    // Wait until tool finished and core sent the image-bearing request to the LLM.
    timeout(DEFAULT_TIMEOUT, second_llm_gate.reached())
        .await
        .expect("second LLM request reached");
    assert_eq!(llm.raw_requests().len(), 2);
    let messages_before_kill = llm.raw_requests()[1]["messages"].clone();

    // SIGKILL core after tool finished, then restart.
    let status = core.sigkill().await;
    assert_killed_by_sigkill(status, &core.stderr(), None);
    cli.close();
    second_llm_gate.open();

    core.restart().await;
    let mut cli2 = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    cli2.request_ok(
        "events.subscribe",
        json!({
            "name": "replay",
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
    assert_eq!(completed["data"]["text"].as_str(), Some("after restart"));

    let raw_reqs = llm.raw_requests();
    assert_eq!(raw_reqs.len(), 3);
    assert_eq!(
        raw_reqs[2]["messages"], messages_before_kill,
        "restarted core must send identical messages"
    );
}

#[tokio::test]
async fn earlier_runs_omit_images_limits_keep_newest_and_bad_images_do_not_fail_run() {
    let mcp = FakeMcp::start().await;
    let shot_counter = Arc::new(AtomicUsize::new(0));
    mcp.tool("shot_a", empty_schema())
        .blocks_handler({
            let counter = Arc::clone(&shot_counter);
            move |_args| {
                let n = counter.fetch_add(1, Ordering::SeqCst) as u8;
                async move {
                    // Return 3 distinct PNGs per call.
                    Ok(vec![
                        ToolContent::image(b64(&png_bytes(n * 10 + 1)), "image/png"),
                        ToolContent::image(b64(&png_bytes(n * 10 + 2)), "image/png"),
                        ToolContent::image(b64(&png_bytes(n * 10 + 3)), "image/png"),
                    ])
                }
            }
        })
        .register();

    let mut oversized = b"\x89PNG\r\n\x1a\n".to_vec();
    oversized.resize(5 * 1024 * 1024 + 1, 0x55);
    mcp.tool("bad_imgs", empty_schema())
        .blocks(vec![
            ToolContent::image("not-valid-base64!!!", "image/png"),
            ToolContent::image(b64(&jpeg_bytes(9)), "image/png"),
            ToolContent::image(b64(b"GIF89a123456"), "image/gif"),
            ToolContent::image(b64(&oversized), "image/png"),
            ToolContent::image("", "image/png"),
        ])
        .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let prompt = req
            .messages
            .iter()
            .rev()
            .find(|m| m.is_user() && m.images.is_empty())
            .and_then(|m| m.content.as_deref())
            .unwrap_or("");
        let results = req.tool_results();
        if prompt == "run1" {
            if results.is_empty() {
                Reply::tool("demo__shot_a", json!({}))
            } else {
                Reply::text("run1 done")
            }
        } else if prompt == "run2" {
            // 4 turns of 3 images each = 12 images total (over the 10-image limit).
            if results.len() < 4 {
                Reply::tool("demo__shot_a", json!({}))
            } else {
                Reply::text("run2 done")
            }
        } else {
            // run3: call bad_imgs tool
            if results.is_empty() {
                Reply::tool("demo__bad_imgs", json!({}))
            } else {
                Reply::text("run3 done")
            }
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &vision_config(llm.base_url(), mcp.url(), true, "10s"),
        &[("prompt.md", "You inspect images.")],
    );
    core.start().await;

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe("events", json!({ "origin": "self", "types": ["run.*"] }))
        .await;

    // Run 1: produces 3 images and completes.
    let r1 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-hist",
            "request_id": "req-1",
            "input": [{ "type": "text", "text": "run1" }],
        }))
        .await;
    let r1_id = r1["run_id"].as_str().unwrap().to_owned();
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(r1_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    // Run 2: starts in same session. First request must NOT include Run 1's images,
    // only Run 1's text marker. Then 4 turns produce 12 images; final request keeps newest 10.
    let r2 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-hist",
            "request_id": "req-2",
            "input": [{ "type": "text", "text": "run2" }],
        }))
        .await;
    let r2_id = r2["run_id"].as_str().unwrap().to_owned();
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(r2_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    let reqs = llm.requests();
    // Run 1 had 2 LLM requests (idx 0, 1). Run 2's first request is idx 2.
    assert!(
        reqs[2].images().is_empty(),
        "earlier run's images must not be sent in run 2"
    );
    assert!(
        reqs[2].messages.iter().any(|m| m.is_tool()
            && m.content
                .as_deref()
                .unwrap_or("")
                .contains("[image image/png]")),
        "earlier run's text marker must remain in history"
    );

    // Run 2's final request (idx 6) has 12 stored images in this run -> newest 10 kept, 2 omitted.
    let r2_final = &reqs[6];
    let r2_images = r2_final.images();
    assert_eq!(r2_images.len(), 10, "must cap at 10 images");
    // Call 0 was run 1 (tags 1,2,3). Run 2 calls are n=1..=4 (tags 11,12,13; 21,22,23; 31,32,33; 41,42,43).
    // Newest 10 are: 13, 21, 22, 23, 31, 32, 33, 41, 42, 43.
    let expected_tags: [u8; 10] = [13, 21, 22, 23, 31, 32, 33, 41, 42, 43];
    for (img, tag) in r2_images.iter().zip(expected_tags) {
        assert_eq!(
            img.url,
            format!("data:image/png;base64,{}", b64(&png_bytes(tag)))
        );
    }
    let has_omission_note = r2_final.messages.iter().any(|m| {
        m.is_user()
            && !m.images.is_empty()
            && m.content
                .as_deref()
                .unwrap_or("")
                .contains("2 older images")
    });
    assert!(
        has_omission_note,
        "must note that 2 older images are no longer attached"
    );

    // Run 3: bad/unsupported/oversized/empty images do not fail the run.
    let r3 = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-bad",
            "request_id": "req-3",
            "input": [{ "type": "text", "text": "run3" }],
        }))
        .await;
    let r3_id = r3["run_id"].as_str().unwrap().to_owned();
    let r3_done = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(r3_id.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(r3_done["data"]["text"].as_str(), Some("run3 done"));
    let r3_final = llm.requests().pop().unwrap();
    assert!(r3_final.images().is_empty());
    let bad_tool_text = &r3_final.tool_results()[0].text;
    assert!(bad_tool_text.contains("invalid base64"));
    assert!(bad_tool_text.contains("signature"));
    assert!(bad_tool_text.contains("unsupported"));
    assert!(bad_tool_text.contains("5 MiB"));
    assert!(bad_tool_text.contains("empty"));
}

#[tokio::test]
async fn vision_false_matches_legacy_and_switching_off_on_restart_sends_no_images() {
    let img = png_bytes(77);
    let mcp = FakeMcp::start().await;
    mcp.tool("shot_a", empty_schema())
        .blocks(vec![
            ToolContent::text("caption"),
            ToolContent::image(b64(&img), "image/png"),
        ])
        .register();

    // Part A: vision: false stores nothing and sends legacy `[image image/png omitted]`.
    let llm_off = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        if req.tool_results().is_empty() {
            Reply::tool("demo__shot_a", json!({}))
        } else {
            Reply::text("legacy ok")
        }
    }))
    .await;

    let mut core_off = CoreHarness::new(
        &vision_config(llm_off.base_url(), mcp.url(), false, "5s"),
        &[("prompt.md", "You are helpful.")],
    );
    core_off.start().await;

    let mut cli = PluginClient::connect(&core_off.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "events",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;
    let started = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-off",
            "request_id": "req-off",
            "input": [{ "type": "text", "text": "go" }],
        }))
        .await;
    let run_id = started["run_id"].as_str().unwrap().to_owned();
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(run_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    let raw_off = &llm_off.raw_requests()[1];
    let msgs_off = raw_off["messages"].as_array().unwrap();
    // [system, user, assistant, tool] — NO trailing image user message!
    assert_eq!(msgs_off.len(), 4);
    assert_eq!(msgs_off[3]["role"], "tool");
    assert_eq!(
        msgs_off[3]["content"].as_str(),
        Some("caption\n[image image/png omitted]")
    );
    assert_eq!(count_stored_images(core_off.db_path()).await, 0);

    // Part B: start with vision: true, SIGKILL after tool finishes, switch vision: false, restart.
    let gate = Gate::new();
    let second_calls = Arc::new(AtomicUsize::new(0));
    let llm_toggle = FakeLlm::start({
        let gate = gate.clone();
        let calls = Arc::clone(&second_calls);
        Arc::new(move |req: &ChatRequest| {
            if req.tool_results().is_empty() {
                Reply::tool("demo__shot_a", json!({}))
            } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Reply::text("before toggle").gate(gate.clone())
            } else {
                Reply::text("after toggle")
            }
        })
    })
    .await;

    let mut core_toggle = CoreHarness::new(
        &vision_config(llm_toggle.base_url(), mcp.url(), true, "5s"),
        &[("prompt.md", "You are helpful.")],
    );
    core_toggle.start().await;

    let mut cli2 = PluginClient::connect(&core_toggle.ws_url(), CLI_TOKEN).await;
    cli2.initialize(&[]).await;
    let started2 = cli2
        .start_run(json!({
            "agent": "assistant",
            "session": "s-toggle",
            "request_id": "req-toggle",
            "input": [{ "type": "text", "text": "go" }],
        }))
        .await;
    let run_id2 = started2["run_id"].as_str().unwrap().to_owned();

    timeout(DEFAULT_TIMEOUT, gate.reached())
        .await
        .expect("second LLM request reached");
    assert_eq!(llm_toggle.requests()[1].images().len(), 1);

    let status = core_toggle.sigkill().await;
    assert_killed_by_sigkill(status, &core_toggle.stderr(), None);
    cli2.close();
    gate.open();

    // Flip `vision: false` in config before restarting core.
    std::fs::write(
        core_toggle.config_path(),
        vision_config(llm_toggle.base_url(), mcp.url(), false, "5s"),
    )
    .expect("rewrite config with vision: false");

    core_toggle.restart().await;
    let mut cli3 = PluginClient::connect(&core_toggle.ws_url(), CLI_TOKEN).await;
    cli3.initialize(&[]).await;
    cli3.request_ok(
        "events.subscribe",
        json!({
            "name": "replay",
            "from": "earliest",
            "filter": { "origin": "self", "types": ["run.*"] },
        }),
    )
    .await;
    let done = cli3
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(run_id2.as_str())
                && ev["type"].as_str() == Some("run.completed")
        })
        .await;
    assert_eq!(done["data"]["text"].as_str(), Some("after toggle"));

    let after_toggle_req = &llm_toggle.requests()[2];
    assert!(
        after_toggle_req.images().is_empty(),
        "switching vision off before restart must send no images"
    );
}

#[tokio::test]
async fn cancelled_blocked_timed_out_and_unknown_behave_as_before_with_vision_true() {
    let mcp = FakeMcp::start().await;
    let slow_gate = Gate::new();
    mcp.tool("slow_op", empty_schema())
        .text("too late")
        .gate(slow_gate.clone())
        .register();
    mcp.tool("blocked_op", empty_schema())
        .text("should never run")
        .register();

    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        let prompt = req
            .messages
            .iter()
            .rev()
            .find(|m| m.is_user() && m.images.is_empty())
            .and_then(|m| m.content.as_deref())
            .unwrap_or("");
        let results = req.tool_results();
        if !results.is_empty() {
            return Reply::text(format!("got {}", results[0].text));
        }
        match prompt {
            "block" => Reply::tool("demo__blocked_op", json!({})),
            "timeout" | "cancel" => Reply::tool("demo__slow_op", json!({})),
            _ => Reply::text("ok"),
        }
    }))
    .await;

    let mut core = CoreHarness::new(
        &vision_config(llm.base_url(), mcp.url(), true, "300ms"),
        &[("prompt.md", "You are helpful.")],
    );
    core.start().await;

    // Connect gate plugin that blocks `demo.blocked_op`.
    let mut gate_plugin = PluginClient::connect(&core.ws_url(), GATE_TOKEN).await;
    gate_plugin.initialize(&["tool.before"]).await;
    let gate_task = tokio::spawn(async move {
        let hook = gate_plugin.next_hook(DEFAULT_TIMEOUT).await;
        hook.reply(json!({ "action": "block", "reason": "denied by policy" }));
    });

    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe(
        "events",
        json!({ "origin": "self", "types": ["run.*", "tool.*"] }),
    )
    .await;

    // 1. Blocked tool.
    let r_block = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-block",
            "request_id": "req-block",
            "input": [{ "type": "text", "text": "block" }],
        }))
        .await;
    let block_id = r_block["run_id"].as_str().unwrap().to_owned();
    let block_ev = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(block_id.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(block_ev["data"]["outcome"], "blocked");
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(block_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;
    gate_task.await.unwrap();

    // 2. Timed out tool -> unknown outcome.
    let r_to = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-timeout",
            "request_id": "req-timeout",
            "input": [{ "type": "text", "text": "timeout" }],
        }))
        .await;
    let to_id = r_to["run_id"].as_str().unwrap().to_owned();
    let to_ev = cli
        .next_event_matching(DEFAULT_TIMEOUT, |ev| {
            ev["run_id"].as_str() == Some(to_id.as_str())
                && ev["type"].as_str() == Some("tool.completed")
        })
        .await;
    assert_eq!(to_ev["data"]["outcome"], "unknown");
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(to_id.as_str())
            && ev["type"].as_str() == Some("run.completed")
    })
    .await;

    // 3. Cancelled run while tool is running -> run.cancelled.
    let r_cancel = cli
        .start_run(json!({
            "agent": "assistant",
            "session": "s-cancel",
            "request_id": "req-cancel",
            "input": [{ "type": "text", "text": "cancel" }],
        }))
        .await;
    let cancel_id = r_cancel["run_id"].as_str().unwrap().to_owned();
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(cancel_id.as_str())
            && ev["type"].as_str() == Some("tool.started")
    })
    .await;
    cli.request_ok("run.cancel", json!({ "run_id": cancel_id }))
        .await;
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        ev["run_id"].as_str() == Some(cancel_id.as_str())
            && ev["type"].as_str() == Some("run.cancelled")
    })
    .await;

    slow_gate.open();
    assert_eq!(count_stored_images(core.db_path()).await, 0);
}

#[tokio::test]
async fn largest_accepted_images_arrive_and_one_more_is_left_out() {
    const MIB: usize = 1024 * 1024;
    let png = |size: usize| {
        let mut bytes = png_bytes(7);
        bytes.resize(size, 0x5A);
        b64(&bytes)
    };
    let mcp = FakeMcp::start().await;
    mcp.tool("shot_a", empty_schema())
        .blocks(vec![
            ToolContent::image(png(5 * MIB), "image/png"),
            ToolContent::image(png(5 * MIB), "image/png"),
            ToolContent::image(png(2 * MIB), "image/png"),
            ToolContent::image(png(MIB), "image/png"),
        ])
        .register();
    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        match req.tool_results().first() {
            None => Reply::tool("demo__shot_a", json!({})),
            Some(result) => Reply::text(format!("{}|{}", req.images().len(), result.text)),
        }
    }))
    .await;
    let mut core = CoreHarness::new(
        &vision_config(llm.base_url(), mcp.url(), true, "20s"),
        &[("prompt.md", "You inspect images.")],
    );
    core.start().await;
    let done = run_once(&core, "s-large").await;
    assert_eq!(done["type"], "run.completed", "{done}");
    let text = done["data"]["text"].as_str().unwrap();
    assert!(text.starts_with("3|[image image/png]\n"), "{text}");
    assert!(text.ends_with("total image size limit exceeded]"), "{text}");
}

#[tokio::test]
async fn image_data_in_an_endpoint_error_is_removed() {
    let mcp = FakeMcp::start().await;
    let image = b64(&png_bytes(9));
    mcp.tool("shot_a", empty_schema())
        .blocks(vec![ToolContent::image(&image, "image/png")])
        .register();
    let llm = FakeLlm::start(Arc::new(|req: &ChatRequest| {
        if req.tool_results().is_empty() {
            return Reply::tool("demo__shot_a", json!({}));
        }
        let data = req.images()[0].url.clone();
        let long = "QUJD".repeat(200);
        Reply::status(400, format!("cannot read {data} or {long} in messages.3"))
    }))
    .await;
    let mut core = CoreHarness::new(
        &vision_config(llm.base_url(), mcp.url(), true, "5s"),
        &[("prompt.md", "You inspect images.")],
    );
    core.start().await;
    let done = run_once(&core, "s-echo").await;
    assert_eq!(done["type"], "run.failed");
    let message = done["data"]["message"].as_str().unwrap();
    assert!(
        message.ends_with(
            "cannot read data:image/png;base64,[data removed] or [data removed] in messages.3"
        ),
        "{message}"
    );
    assert!(!core.stderr().contains(&image));
}

/// Starts one run and returns the event that ended it.
async fn run_once(core: &CoreHarness, session: &str) -> Value {
    let mut cli = PluginClient::connect(&core.ws_url(), CLI_TOKEN).await;
    cli.initialize(&[]).await;
    cli.subscribe("events", json!({ "origin": "self", "types": ["run.*"] }))
        .await;
    cli.start_run(json!({
        "agent": "assistant",
        "session": session,
        "request_id": format!("req-{session}"),
        "input": [{ "type": "text", "text": "Look" }],
    }))
    .await;
    cli.next_event_matching(DEFAULT_TIMEOUT, |ev| {
        matches!(ev["type"].as_str(), Some("run.completed" | "run.failed"))
    })
    .await
}
