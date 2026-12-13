mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use testkit::{ExecutionOutcome, FakeMcp, Gate, wait_until};

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": { "text": { "type": "string" } },
        "required": ["text"],
    })
}

async fn rpc(mcp: &FakeMcp, body: Value) -> Value {
    let (addr, path) = common::endpoint(mcp.url());
    let mut response = common::post_mcp(addr, &path, &body.to_string()).await;
    assert_eq!(response.status, 200, "unexpected HTTP status");
    let bytes = response.read_all().await;
    serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        panic!(
            "invalid JSON-RPC response ({error}): {}",
            String::from_utf8_lossy(&bytes)
        )
    })
}

async fn call_tool(mcp: &FakeMcp, name: &str, arguments: Value, meta: Value) -> Value {
    rpc(
        mcp,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": arguments,
                "_meta": meta,
            },
        }),
    )
    .await
}

fn call_body(name: &str, arguments: Value, meta: Value) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": name,
            "arguments": arguments,
            "_meta": meta,
        },
    })
    .to_string()
}

#[tokio::test]
async fn records_call_before_handler_and_captures_meta() {
    let mcp = FakeMcp::start().await;
    mcp.tool("echo", schema())
        .description("Echo text")
        .handler(|arguments| async move {
            Ok(format!(
                "echo: {}",
                arguments
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
            ))
        })
        .register();

    let result = call_tool(
        &mcp,
        "echo",
        json!({ "text": "hi" }),
        json!({ "weftline/run_id": "run-1", "weftline/call_id": "call-1" }),
    )
    .await;
    assert_eq!(result["result"]["content"][0]["text"], "echo: hi");
    assert_eq!(result["result"]["isError"], false);

    let calls = mcp.calls();
    assert_eq!(calls.len(), 1);
    let call = &calls[0];
    assert_eq!(call.tool, "echo");
    assert_eq!(
        call.arguments.get("text").and_then(Value::as_str),
        Some("hi")
    );
    assert_eq!(call.run_id.as_deref(), Some("run-1"));
    assert_eq!(call.call_id.as_deref(), Some("call-1"));
    assert_eq!(call.meta.get("weftline/run_id"), Some(&json!("run-1")));
    assert_eq!(call.meta.get("weftline/call_id"), Some(&json!("call-1")));
    assert!(!call.cancelled);
    let finished = call.finished_at.expect("finished timestamp");
    assert!(finished >= call.started_at);
    assert_eq!(
        call.outcome,
        Some(ExecutionOutcome::Ok("echo: hi".to_owned()))
    );
    assert_eq!(mcp.calls_of("echo").len(), 1);
    assert_eq!(mcp.calls_of("other").len(), 0);
    assert_eq!(mcp.executions("call-1").len(), 1);
    assert_eq!(mcp.executions("call-2").len(), 0);
}

#[tokio::test]
async fn lists_registered_tools_with_schemas() {
    let mcp = FakeMcp::start().await;
    mcp.tool("echo", schema())
        .description("Echo text")
        .text("ok")
        .register();

    let result = rpc(
        &mcp,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )
    .await;
    let tools = result["result"]["tools"].as_array().expect("tools array");
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "echo");
    assert_eq!(tools[0]["description"], "Echo text");
    assert_eq!(tools[0]["inputSchema"]["type"], "object");
    assert_eq!(
        tools[0]["inputSchema"]["properties"]["text"]["type"],
        "string"
    );
}

#[tokio::test]
async fn gate_blocks_after_recording_and_before_handler() {
    let gate = Gate::new();
    let ran = Arc::new(AtomicBool::new(false));
    let handler_ran = ran.clone();
    let mcp = FakeMcp::start().await;
    mcp.tool("slow", schema())
        .handler(move |_arguments| {
            let handler_ran = handler_ran.clone();
            async move {
                handler_ran.store(true, Ordering::SeqCst);
                Ok("done".to_owned())
            }
        })
        .gate(gate.clone())
        .register();

    let (addr, path) = common::endpoint(mcp.url());
    let body = call_body("slow", json!({ "text": "x" }), json!({}));
    let task = tokio::spawn(async move {
        let mut response = common::post_mcp(addr, &path, &body).await;
        let bytes = response.read_all().await;
        serde_json::from_slice::<Value>(&bytes).expect("JSON-RPC response")
    });

    gate.reached().await;
    let calls = mcp.calls_of("slow");
    assert_eq!(
        calls.len(),
        1,
        "the call must be recorded before the handler"
    );
    assert!(calls[0].finished_at.is_none());
    assert!(!ran.load(Ordering::SeqCst));

    gate.open();
    let response = task.await.expect("call task");
    assert_eq!(response["result"]["content"][0]["text"], "done");
    assert!(ran.load(Ordering::SeqCst));

    wait_until(Duration::from_secs(2), "slow call to finish", || {
        let mcp = &mcp;
        async move {
            mcp.calls_of("slow")
                .first()
                .and_then(|execution| execution.finished_at)
                .map(|_| ())
        }
    })
    .await;
}

#[tokio::test]
async fn failing_tool_returns_tool_level_error() {
    let mcp = FakeMcp::start().await;
    mcp.tool("bad", schema()).fail("boom").register();

    let result = call_tool(&mcp, "bad", json!({ "text": "x" }), json!({})).await;
    assert_eq!(result["result"]["isError"], true);
    assert_eq!(result["result"]["content"][0]["text"], "boom");

    let call = &mcp.calls_of("bad")[0];
    assert_eq!(
        call.outcome,
        Some(ExecutionOutcome::Error("boom".to_owned()))
    );
    assert!(call.finished_at.is_some());
    assert!(!call.cancelled);
}

#[tokio::test]
async fn stop_and_restart_on_the_same_port_keep_recordings() {
    let mcp = FakeMcp::start().await;
    mcp.tool("echo", schema())
        .handler(|arguments| async move {
            Ok(format!(
                "echo: {}",
                arguments
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
            ))
        })
        .register();
    let url = mcp.url().to_owned();

    let first = call_tool(
        &mcp,
        "echo",
        json!({ "text": "one" }),
        json!({ "weftline/call_id": "call-a" }),
    )
    .await;
    assert_eq!(first["result"]["content"][0]["text"], "echo: one");

    mcp.stop().await;
    mcp.restart().await;

    assert_eq!(mcp.url(), url);
    let listed = rpc(
        &mcp,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )
    .await;
    assert_eq!(listed["result"]["tools"][0]["name"], "echo");

    let second = call_tool(
        &mcp,
        "echo",
        json!({ "text": "two" }),
        json!({ "weftline/call_id": "call-b" }),
    )
    .await;
    assert_eq!(second["result"]["content"][0]["text"], "echo: two");

    let calls = mcp.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].call_id.as_deref(), Some("call-a"));
    assert_eq!(calls[1].call_id.as_deref(), Some("call-b"));
}

#[tokio::test]
async fn max_concurrent_counts_running_handlers() {
    let mcp = FakeMcp::start().await;
    mcp.tool("slow", schema())
        .handler(|_arguments| async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            Ok("done".to_owned())
        })
        .register();

    let (addr, path) = common::endpoint(mcp.url());
    let mut tasks = Vec::new();
    for _ in 0..3 {
        let body = call_body("slow", json!({ "text": "x" }), json!({}));
        let path = path.clone();
        tasks.push(tokio::spawn(async move {
            let mut response = common::post_mcp(addr, &path, &body).await;
            response.read_all().await
        }));
    }

    wait_until(
        Duration::from_secs(3),
        "three MCP tool handlers in flight",
        || {
            let mcp = &mcp;
            async move { (mcp.max_concurrent() >= 3).then_some(()) }
        },
    )
    .await;

    for task in tasks {
        task.await.expect("tool call task");
    }
    assert_eq!(mcp.max_concurrent(), 3);
    assert_eq!(mcp.calls().len(), 3);
}

#[tokio::test]
async fn dropped_request_marks_execution_cancelled() {
    let gate = Gate::new();
    let mcp = FakeMcp::start().await;
    mcp.tool("blocked", schema())
        .handler(|_arguments| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok("late".to_owned())
        })
        .gate(gate.clone())
        .register();

    let (addr, path) = common::endpoint(mcp.url());
    let body = call_body("blocked", json!({ "text": "x" }), json!({}));
    let request = tokio::spawn(async move {
        let mut response = common::post_mcp(addr, &path, &body).await;
        response.read_all().await
    });

    gate.reached().await;
    assert!(mcp.calls_of("blocked")[0].finished_at.is_none());
    request.abort();
    let _ = request.await;

    wait_until(Duration::from_secs(5), "cancelled execution", || {
        let mcp = &mcp;
        async move {
            mcp.calls_of("blocked")
                .first()
                .filter(|execution| execution.cancelled)
                .map(|_| ())
        }
    })
    .await;

    let call = &mcp.calls_of("blocked")[0];
    assert!(call.cancelled);
    assert!(call.finished_at.is_some());
    gate.open();
}

#[tokio::test]
async fn blocks_tool_returns_text_and_image_content_blocks() {
    use testkit::ToolContent;

    let mcp = FakeMcp::start().await;
    let expected = vec![
        ToolContent::text("caption"),
        ToolContent::image("iVBORw0KGgo=", "image/png"),
    ];
    mcp.tool("render", schema())
        .blocks(expected.clone())
        .register();

    let result = call_tool(&mcp, "render", json!({ "text": "x" }), json!({})).await;
    assert_eq!(result["result"]["isError"], false);
    let content = result["result"]["content"]
        .as_array()
        .expect("content array");
    assert_eq!(content.len(), 2);
    assert_eq!(content[0]["type"], "text");
    assert_eq!(content[0]["text"], "caption");
    assert_eq!(content[1]["type"], "image");
    assert_eq!(content[1]["mimeType"], "image/png");
    assert_eq!(content[1]["data"], "iVBORw0KGgo=");

    let call = &mcp.calls_of("render")[0];
    assert_eq!(call.outcome, Some(ExecutionOutcome::Ok("caption".into())));
    assert_eq!(call.content, expected);
}
