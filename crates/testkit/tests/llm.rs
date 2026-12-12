mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use serde_json::{Value, json};
use testkit::{ChatRequest, FakeLlm, Gate, Reply, ToolCall, wait_until};

fn body(messages: Value) -> String {
    json!({
        "model": "fake-model",
        "stream": true,
        "messages": messages,
    })
    .to_string()
}

fn simple_body() -> String {
    body(json!([{ "role": "user", "content": "hello" }]))
}

async fn collect(fake: &FakeLlm, body: &str) -> (Vec<Value>, Vec<String>) {
    let mut response = common::post_json(fake.addr(), "/v1/chat/completions", body).await;
    assert_eq!(response.status, 200);
    let events = response.read_sse_all().await;
    assert_eq!(
        events.last().map(String::as_str),
        Some("[DONE]"),
        "stream must end with [DONE]: {events:?}"
    );
    let chunks = events[..events.len() - 1]
        .iter()
        .map(|event| serde_json::from_str::<Value>(event).expect("chunk is JSON"))
        .collect();
    (chunks, events)
}

fn merged_text(chunks: &[Value]) -> String {
    let mut text = String::new();
    for chunk in chunks {
        if let Some(piece) = chunk["choices"][0]["delta"]["content"].as_str() {
            text.push_str(piece);
        }
    }
    text
}

#[derive(Default, Debug)]
struct MergedCall {
    id: String,
    name: String,
    arguments: String,
}

fn merged_calls(chunks: &[Value]) -> Vec<MergedCall> {
    let mut calls: Vec<MergedCall> = Vec::new();
    for chunk in chunks {
        let Some(parts) = chunk["choices"][0]["delta"]["tool_calls"].as_array() else {
            continue;
        };
        for part in parts {
            let index = part["index"].as_u64().expect("tool call index") as usize;
            while calls.len() <= index {
                calls.push(MergedCall::default());
            }
            let call = &mut calls[index];
            if let Some(id) = part["id"].as_str() {
                call.id.push_str(id);
            }
            if let Some(name) = part["function"]["name"].as_str() {
                call.name.push_str(name);
            }
            if let Some(arguments) = part["function"]["arguments"].as_str() {
                call.arguments.push_str(arguments);
            }
        }
    }
    calls
}

#[tokio::test]
async fn text_stream_is_valid_openai_chunks() {
    let fake = FakeLlm::start(Arc::new(|_request| Reply::text("Hello, streamed world"))).await;
    let (chunks, events) = collect(&fake, &simple_body()).await;
    assert!(events.len() >= 4, "expected several chunks and [DONE]");

    for chunk in &chunks {
        assert_eq!(chunk["object"], "chat.completion.chunk");
        assert_eq!(chunk["choices"][0]["index"], 0);
        assert_eq!(chunk["model"], "fake-model");
    }
    assert_eq!(chunks[0]["choices"][0]["delta"]["role"], "assistant");
    let content_chunks = chunks
        .iter()
        .filter(|chunk| chunk["choices"][0]["delta"]["content"].is_string())
        .count();
    assert!(
        content_chunks >= 2,
        "text must be split over several chunks"
    );
    assert_eq!(merged_text(&chunks), "Hello, streamed world");
    assert_eq!(
        chunks.last().expect("finish chunk")["choices"][0]["finish_reason"],
        "stop"
    );
}

#[tokio::test]
async fn tool_arguments_are_split_and_merge_back_to_json() {
    let fake = FakeLlm::start(Arc::new(|_request| {
        Reply::tools([
            ToolCall::new("music__play", json!({ "track": "abc", "volume": 7 })),
            ToolCall::new("music__stop", json!({})),
        ])
    }))
    .await;
    let (chunks, _events) = collect(&fake, &simple_body()).await;

    assert_eq!(
        chunks.last().expect("finish chunk")["choices"][0]["finish_reason"],
        "tool_calls"
    );
    let calls = merged_calls(&chunks);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].name, "music__play");
    assert_eq!(calls[1].name, "music__stop");
    assert!(!calls[0].id.is_empty());
    assert_eq!(
        serde_json::from_str::<Value>(&calls[0].arguments).expect("merged arguments are JSON"),
        json!({ "track": "abc", "volume": 7 })
    );
    assert_eq!(
        serde_json::from_str::<Value>(&calls[1].arguments).expect("merged arguments are JSON"),
        json!({})
    );

    let argument_chunks = chunks
        .iter()
        .filter(|chunk| {
            chunk["choices"][0]["delta"]["tool_calls"]
                .as_array()
                .is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|part| part["function"]["arguments"].is_string())
                })
        })
        .count();
    assert!(
        argument_chunks >= 4,
        "each call's arguments must arrive in at least two chunks"
    );
}

#[tokio::test]
async fn same_conversation_gets_the_same_answer() {
    let fake = FakeLlm::start(Arc::new(|request: &ChatRequest| {
        Reply::text(format!(
            "you said: {}",
            request.last_user_text().unwrap_or("nothing")
        ))
    }))
    .await;
    let request = body(json!([{ "role": "user", "content": "repeat me" }]));

    let (first, _) = collect(&fake, &request).await;
    let (second, _) = collect(&fake, &request).await;

    assert_eq!(merged_text(&first), merged_text(&second));
    assert_eq!(merged_text(&first), "you said: repeat me");
    let seen = fake.requests();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0], seen[1]);
}

#[tokio::test]
async fn request_exposes_history_tools_and_tool_results() {
    let seen = Arc::new(Mutex::new(None::<ChatRequest>));
    let seen_by_script = seen.clone();
    let fake = FakeLlm::start(Arc::new(move |request| {
        *seen_by_script.lock().expect("seen lock") = Some(request.clone());
        Reply::text("ok")
    }))
    .await;

    let request = json!({
        "model": "fake-model",
        "stream": true,
        "messages": [
            { "role": "system", "content": "be brief" },
            { "role": "user", "content": "find it" },
            {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": {
                        "name": "lookup",
                        "arguments": "{\"q\":\"bob\"}"
                    }
                }]
            },
            { "role": "tool", "tool_call_id": "call_1", "content": "found bob" }
        ],
        "tools": [{
            "type": "function",
            "function": {
                "name": "lookup",
                "description": "Find someone",
                "parameters": { "type": "object", "properties": { "q": { "type": "string" } } }
            }
        }]
    })
    .to_string();
    let _ = collect(&fake, &request).await;

    let request = seen
        .lock()
        .expect("seen lock")
        .clone()
        .expect("script saw the request");
    assert_eq!(request.model, "fake-model");
    assert_eq!(request.last_user_text(), Some("find it"));
    assert_eq!(request.tool_results().len(), 1);
    assert_eq!(request.tool_results()[0].call_id, "call_1");
    assert_eq!(request.tool_results()[0].text, "found bob");
    assert_eq!(request.offered_tools().len(), 1);
    assert_eq!(request.offered_tools()[0].name, "lookup");
    assert_eq!(request.offered_tools()[0].parameters["type"], "object");
}

#[tokio::test]
async fn invalid_tool_history_is_rejected_with_400() {
    let fake = FakeLlm::start(Arc::new(|_request| Reply::text("must not run"))).await;

    let missing = json!({
        "model": "fake-model",
        "messages": [
            { "role": "user", "content": "go" },
            {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": { "name": "lookup", "arguments": "{}" }
                }]
            }
        ]
    })
    .to_string();
    let mut response = common::post_json(fake.addr(), "/v1/chat/completions", &missing).await;
    assert_eq!(response.status, 400);
    let body = response.text().await;
    assert!(
        body.contains("must be followed by tool messages"),
        "unexpected error body: {body}"
    );

    let orphan = json!({
        "model": "fake-model",
        "messages": [
            { "role": "user", "content": "go" },
            { "role": "tool", "tool_call_id": "call_9", "content": "x" }
        ]
    })
    .to_string();
    let mut response = common::post_json(fake.addr(), "/v1/chat/completions", &orphan).await;
    assert_eq!(response.status, 400);
    let body = response.text().await;
    assert!(
        body.contains("not found in 'tool_calls'"),
        "unexpected error body: {body}"
    );

    assert_eq!(fake.requests().len(), 2);
}

#[tokio::test]
async fn gate_sends_first_chunk_then_waits() {
    let gate = Gate::new();
    let script_gate = gate.clone();
    let fake = FakeLlm::start(Arc::new(move |_request| {
        Reply::text("gated answer").gate(script_gate.clone())
    }))
    .await;

    let mut response = common::post_json(fake.addr(), "/v1/chat/completions", &simple_body()).await;
    assert_eq!(response.status, 200);
    let first = response.next_sse().await.expect("first chunk");
    assert!(first.contains("chat.completion.chunk"), "{first}");

    gate.reached().await;
    gate.open();

    let mut events = vec![first];
    events.extend(response.read_sse_all().await);
    assert_eq!(events.last().map(String::as_str), Some("[DONE]"));
    let chunks: Vec<Value> = events[..events.len() - 1]
        .iter()
        .map(|event| serde_json::from_str(event).expect("chunk is JSON"))
        .collect();
    assert_eq!(merged_text(&chunks), "gated answer");
}

#[tokio::test]
async fn cut_after_stops_without_finish_or_done() {
    let fake = FakeLlm::start(Arc::new(|_request| Reply::text("0123456789").cut_after(2))).await;

    let mut response = common::post_json(fake.addr(), "/v1/chat/completions", &simple_body()).await;
    assert_eq!(response.status, 200);
    let events = response.read_sse_all().await;
    assert_eq!(events.len(), 2, "expected exactly two chunks: {events:?}");
    assert!(!events.iter().any(|event| event == "[DONE]"));
    for event in &events {
        serde_json::from_str::<Value>(event).expect("chunk is JSON");
    }
}

#[tokio::test]
async fn hang_sends_headers_and_keeps_the_body_pending() {
    let fake = FakeLlm::start(Arc::new(|_request| Reply::text("never").hang())).await;

    let mut response = common::post_json(fake.addr(), "/v1/chat/completions", &simple_body()).await;
    assert_eq!(response.status, 200);
    assert_eq!(
        response.headers.get("content-type").map(String::as_str),
        Some("text/event-stream")
    );
    assert!(
        response.next_sse().now_or_never().is_none(),
        "hang must leave the body pending"
    );
}

#[tokio::test]
async fn status_reply_is_returned_verbatim() {
    let fake = FakeLlm::start(Arc::new(|_request| {
        Reply::status(
            429,
            json!({ "error": { "message": "slow down" } }).to_string(),
        )
    }))
    .await;

    let mut response = common::post_json(fake.addr(), "/v1/chat/completions", &simple_body()).await;
    assert_eq!(response.status, 429);
    let body: Value = serde_json::from_str(&response.text().await).expect("error body is JSON");
    assert_eq!(body["error"]["message"], "slow down");
}

#[tokio::test]
async fn max_concurrent_counts_requests_in_flight() {
    let fake = FakeLlm::start(Arc::new(|_request| {
        Reply::text("slow").delay(Duration::from_millis(200))
    }))
    .await;
    let addr = fake.addr();

    let mut tasks = Vec::new();
    for _ in 0..2 {
        let body = simple_body();
        tasks.push(tokio::spawn(async move {
            let mut response = common::post_json(addr, "/v1/chat/completions", &body).await;
            response.read_sse_all().await
        }));
    }

    wait_until(Duration::from_secs(3), "two LLM requests in flight", || {
        let fake = &fake;
        async move { (fake.max_concurrent() >= 2).then_some(()) }
    })
    .await;

    for task in tasks {
        task.await.expect("request task");
    }
    assert_eq!(fake.max_concurrent(), 2);
}

#[tokio::test]
async fn parses_image_parts_and_tool_results_survives_trailing_image_user_message() {
    let fake = FakeLlm::start(Arc::new(|request| {
        let results = request.tool_results();
        let images = request.images();
        Reply::text(format!("results={} images={}", results.len(), images.len()))
    }))
    .await;

    let body = json!({
        "model": "fake-model",
        "messages": [
            { "role": "user", "content": "show chart" },
            {
                "role": "assistant",
                "content": null,
                "tool_calls": [
                    { "id": "call_1", "type": "function", "function": { "name": "view", "arguments": "{}" } }
                ]
            },
            { "role": "tool", "tool_call_id": "call_1", "content": "[image image/png]" },
            {
                "role": "user",
                "content": [
                    { "type": "text", "text": "Images returned by tool calls above: 1. call_1 (image/png)." },
                    { "type": "image_url", "image_url": { "url": "data:image/png;base64,iVBORw0KGgo=" } }
                ]
            }
        ]
    })
    .to_string();

    let mut response = common::post_json(fake.addr(), "/v1/chat/completions", &body).await;
    assert_eq!(response.status, 200);
    let events = response.read_sse_all().await;
    let chunks: Vec<Value> = events[..events.len() - 1]
        .iter()
        .map(|event| serde_json::from_str(event).expect("chunk is JSON"))
        .collect();
    assert_eq!(merged_text(&chunks), "results=1 images=1");

    let recorded = &fake.requests()[0];
    assert_eq!(recorded.tool_results().len(), 1);
    assert_eq!(recorded.tool_results()[0].call_id, "call_1");
    assert_eq!(recorded.images().len(), 1);
    assert_eq!(
        recorded.images()[0].url,
        "data:image/png;base64,iVBORw0KGgo="
    );
    assert_eq!(recorded.images()[0].detail, None);
    assert_eq!(fake.raw_requests().len(), 1);
}
