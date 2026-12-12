use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::post;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::gate::Gate;

/// Decides the reply from the parsed conversation.
///
/// The script is called for every request, so the fake behaves like a real
/// model: resending the same conversation after a crash produces the same
/// answer.
pub type Script = Arc<dyn Fn(&ChatRequest) -> Reply + Send + Sync>;

/// A Chat Completions request as seen by the fake.
#[derive(Clone, Debug, PartialEq)]
pub struct ChatRequest {
    pub model: String,
    pub messages: Vec<ChatMessage>,
    /// Tools offered by the caller; only `function` tools are represented.
    pub tools: Vec<ToolSpec>,
}

impl ChatRequest {
    /// Text of the newest `user` message, if there is one.
    pub fn last_user_text(&self) -> Option<&str> {
        self.messages
            .iter()
            .rev()
            .find(|message| message.is_user())
            .and_then(|message| message.content.as_deref())
    }

    /// Tool results that appear after the newest plain-text `user` message
    /// (ignoring synthetic `user` messages that carry tool-result images).
    pub fn tool_results(&self) -> Vec<ToolResult> {
        let start = self
            .messages
            .iter()
            .rposition(|message| message.is_user() && message.images.is_empty())
            .map_or(0, |index| index + 1);
        self.messages[start..]
            .iter()
            .filter(|message| message.is_tool())
            .map(|message| ToolResult {
                call_id: message.tool_call_id.clone().unwrap_or_default(),
                text: message.content.clone().unwrap_or_default(),
            })
            .collect()
    }

    /// All `image_url` parts across the request messages, in wire order.
    pub fn images(&self) -> Vec<&ImagePart> {
        self.messages
            .iter()
            .flat_map(|message| message.images.iter())
            .collect()
    }

    pub fn offered_tools(&self) -> &[ToolSpec] {
        &self.tools
    }
}

/// An `image_url` content part parsed from a message's content array.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImagePart {
    pub url: String,
    pub detail: Option<String>,
}

/// One message of the conversation, leniently parsed from the wire format.
#[derive(Clone, Debug, PartialEq)]
pub struct ChatMessage {
    pub role: String,
    pub content: Option<String>,
    pub images: Vec<ImagePart>,
    pub tool_calls: Vec<ModelToolCall>,
    pub tool_call_id: Option<String>,
}

impl ChatMessage {
    pub fn is_system(&self) -> bool {
        self.role == "system"
    }

    pub fn is_user(&self) -> bool {
        self.role == "user"
    }

    pub fn is_assistant(&self) -> bool {
        self.role == "assistant"
    }

    pub fn is_tool(&self) -> bool {
        self.role == "tool"
    }
}

/// A function tool offered in a request.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolSpec {
    pub name: String,
    pub description: Option<String>,
    pub parameters: Value,
}

/// A tool call from an assistant message. `arguments` is the raw JSON text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

/// A `tool` message responding to an earlier tool call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolResult {
    pub call_id: String,
    pub text: String,
}

/// One tool call in a [`Reply`].
#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    pub name: String,
    pub arguments: Value,
}

impl ToolCall {
    pub fn new(name: impl Into<String>, arguments: impl Into<Value>) -> Self {
        Self {
            name: name.into(),
            arguments: arguments.into(),
        }
    }
}

/// What the fake LLM should send for one request.
#[derive(Clone, Debug)]
pub struct Reply {
    body: ReplyBody,
    delay: Duration,
    hang: bool,
    cut_after: Option<usize>,
    gate: Option<Gate>,
}

#[derive(Clone, Debug)]
enum ReplyBody {
    Text(String),
    Tools(Vec<ToolCall>),
    Status { code: u16, body: String },
}

impl Reply {
    /// A text answer, streamed in several chunks.
    pub fn text(text: impl Into<String>) -> Self {
        Self::from_body(ReplyBody::Text(text.into()))
    }

    /// One tool call.
    pub fn tool(name: impl Into<String>, arguments: impl Into<Value>) -> Self {
        Self::tools([ToolCall::new(name, arguments)])
    }

    /// Several tool calls in one assistant message.
    pub fn tools(calls: impl IntoIterator<Item = ToolCall>) -> Self {
        Self::from_body(ReplyBody::Tools(calls.into_iter().collect()))
    }

    /// An immediate HTTP error instead of a stream.
    pub fn status(code: u16, body: impl Into<String>) -> Self {
        Self::from_body(ReplyBody::Status {
            code,
            body: body.into(),
        })
    }

    /// Waits before the first chunk of the body.
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Sends the response headers and then no body until the client leaves.
    pub fn hang(mut self) -> Self {
        self.hang = true;
        self
    }

    /// Stops the stream after `chunks` data chunks, without a finish chunk or
    /// `[DONE]`.
    pub fn cut_after(mut self, chunks: usize) -> Self {
        self.cut_after = Some(chunks);
        self
    }

    /// Sends the first chunk, then waits for the test to open the gate.
    pub fn gate(mut self, gate: Gate) -> Self {
        self.gate = Some(gate);
        self
    }

    fn from_body(body: ReplyBody) -> Self {
        Self {
            body,
            delay: Duration::ZERO,
            hang: false,
            cut_after: None,
            gate: None,
        }
    }
}

/// A scripted OpenAI-compatible Chat Completions server.
pub struct FakeLlm {
    inner: Arc<Inner>,
    addr: SocketAddr,
    base_url: String,
    shutdown: CancellationToken,
    server: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

struct Inner {
    script: Script,
    requests: Mutex<Vec<ChatRequest>>,
    raw_requests: Mutex<Vec<Value>>,
    current: AtomicUsize,
    max: AtomicUsize,
    shutdown: CancellationToken,
}

impl FakeLlm {
    /// Starts the fake on an ephemeral loopback port.
    pub async fn start(script: Script) -> Self {
        let shutdown = CancellationToken::new();
        let inner = Arc::new(Inner {
            script,
            requests: Mutex::new(Vec::new()),
            raw_requests: Mutex::new(Vec::new()),
            current: AtomicUsize::new(0),
            max: AtomicUsize::new(0),
            shutdown: shutdown.clone(),
        });
        let app = Router::new()
            .route("/v1/chat/completions", post(chat))
            .layer(DefaultBodyLimit::disable())
            .with_state(inner.clone());
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("fake LLM should bind a loopback port");
        let addr = listener
            .local_addr()
            .expect("fake LLM listener should have an address");
        let server = tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                let _ = axum::serve(listener, app)
                    .with_graceful_shutdown(async move { shutdown.cancelled_owned().await })
                    .await;
            }
        });
        Self {
            inner,
            addr,
            base_url: format!("http://{addr}/v1"),
            shutdown,
            server: Mutex::new(Some(server)),
        }
    }

    /// Base URL for an OpenAI client; ends in `/v1`.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Address the fake is listening on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Every parsed request received so far, in order.
    pub fn requests(&self) -> Vec<ChatRequest> {
        self.inner
            .requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Every raw JSON request body received so far, in order.
    pub fn raw_requests(&self) -> Vec<Value> {
        self.inner
            .raw_requests
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Highest number of requests handled at the same time.
    pub fn max_concurrent(&self) -> usize {
        self.inner.max.load(Ordering::SeqCst)
    }
}

impl Drop for FakeLlm {
    fn drop(&mut self) {
        self.shutdown.cancel();
        let server = self
            .server
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(server) = server {
            server.abort();
        }
    }
}

struct Active(Arc<Inner>);

impl Active {
    fn enter(inner: Arc<Inner>) -> Self {
        let current = inner.current.fetch_add(1, Ordering::SeqCst) + 1;
        inner.max.fetch_max(current, Ordering::SeqCst);
        Self(inner)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.0.current.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn chat(State(inner): State<Arc<Inner>>, body: String) -> Response {
    let raw: Value = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(error) => return error_response(400, &openai_error(&format!("invalid JSON: {error}"))),
    };
    let request = match parse_chat_request_value(&raw) {
        Ok(request) => request,
        Err(message) => return error_response(400, &openai_error(&message)),
    };
    let history_error = validate_history(&request.messages);
    inner
        .requests
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(request.clone());
    inner
        .raw_requests
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(raw);
    if let Some(message) = history_error {
        return error_response(400, &openai_error(&message));
    }

    let active = Active::enter(inner.clone());
    let reply = (inner.script)(&request);
    let Reply {
        body,
        delay,
        hang,
        cut_after,
        gate,
    } = reply;

    let chunks = match body {
        ReplyBody::Status { code, body } => {
            if !delay.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = inner.shutdown.cancelled() => {}
                }
            }
            return error_response(code, &body);
        }
        ReplyBody::Text(text) => text_chunks(&request.model, &text),
        ReplyBody::Tools(calls) => tool_chunks(&request.model, &calls),
    };

    let plan = StreamPlan {
        chunks,
        delay,
        hang,
        cut_after,
        gate,
    };
    stream_response(plan, inner.shutdown.clone(), active)
}

fn text_chunks(model: &str, text: &str) -> Vec<Value> {
    let pieces = split_fragments(text, 3);
    let mut chunks = Vec::new();
    for (index, piece) in pieces.into_iter().enumerate() {
        let mut delta = json!({ "content": piece });
        if index == 0 {
            delta["role"] = json!("assistant");
        }
        chunks.push(sse_chunk(model, delta, None));
    }
    if chunks.is_empty() {
        chunks.push(sse_chunk(
            model,
            json!({ "role": "assistant", "content": "" }),
            None,
        ));
    }
    chunks.push(sse_chunk(model, json!({}), Some("stop")));
    chunks
}

fn tool_chunks(model: &str, calls: &[ToolCall]) -> Vec<Value> {
    let mut chunks = Vec::new();
    for (index, call) in calls.iter().enumerate() {
        let arguments = serde_json::to_string(&call.arguments).unwrap_or_else(|_| "null".into());
        let mut delta = json!({
            "tool_calls": [{
                "index": index,
                "id": format!("call_fake_{index}"),
                "type": "function",
                "function": {
                    "name": call.name,
                    "arguments": "",
                },
            }],
        });
        if index == 0 {
            delta["role"] = json!("assistant");
        }
        chunks.push(sse_chunk(model, delta, None));
        for piece in split_fragments(&arguments, 2) {
            chunks.push(sse_chunk(
                model,
                json!({
                    "tool_calls": [{
                        "index": index,
                        "function": { "arguments": piece },
                    }],
                }),
                None,
            ));
        }
    }
    let finish = if calls.is_empty() {
        "stop"
    } else {
        "tool_calls"
    };
    chunks.push(sse_chunk(model, json!({}), Some(finish)));
    chunks
}

fn sse_chunk(model: &str, delta: Value, finish_reason: Option<&str>) -> Value {
    json!({
        "id": "chatcmpl-testkit",
        "object": "chat.completion.chunk",
        "created": 0,
        "model": model,
        "choices": [{
            "index": 0,
            "delta": delta,
            "finish_reason": finish_reason,
        }],
    })
}

fn split_fragments(text: &str, at_least: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    if chars.is_empty() {
        return Vec::new();
    }
    let count = at_least.max(1).min(chars.len());
    let size = chars.len().div_ceil(count);
    chars
        .chunks(size)
        .map(|chunk| chunk.iter().collect())
        .collect()
}

struct StreamPlan {
    chunks: Vec<Value>,
    delay: Duration,
    hang: bool,
    cut_after: Option<usize>,
    gate: Option<Gate>,
}

fn stream_response(plan: StreamPlan, shutdown: CancellationToken, active: Active) -> Response {
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(8);
    tokio::spawn(async move {
        let _active = active;
        let StreamPlan {
            chunks,
            delay,
            hang,
            cut_after,
            gate,
        } = plan;

        if !delay.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.cancelled() => return,
                _ = tx.closed() => return,
            }
        }
        if hang {
            tokio::select! {
                _ = tx.closed() => {}
                _ = shutdown.cancelled() => {}
            }
            return;
        }

        let mut sent = 0usize;
        for chunk in &chunks {
            if cut_after.is_some_and(|limit| sent >= limit) {
                return;
            }
            if tx.send(Ok(Bytes::from(sse_event(chunk)))).await.is_err() {
                return;
            }
            sent += 1;
            if sent == 1
                && let Some(gate) = &gate
            {
                tokio::select! {
                    _ = gate.wait() => {}
                    _ = tx.closed() => return,
                    _ = shutdown.cancelled() => return,
                }
            }
        }
        if cut_after.is_some_and(|limit| sent >= limit) {
            return;
        }
        let _ = tx.send(Ok(Bytes::from_static(b"data: [DONE]\n\n"))).await;
    });

    let mut rx = rx;
    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .body(Body::from_stream(stream))
        .expect("fake LLM response should be valid")
}

fn sse_event(value: &Value) -> String {
    format!("data: {value}\n\n")
}

fn error_response(code: u16, body: &str) -> Response {
    let status = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(body.to_owned()))
        .expect("fake LLM error response should be valid")
}

fn openai_error(message: &str) -> String {
    json!({
        "error": {
            "message": message,
            "type": "invalid_request_error",
            "param": null,
            "code": null,
        }
    })
    .to_string()
}

fn parse_chat_request_value(value: &Value) -> Result<ChatRequest, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "request body must be a JSON object".to_owned())?;
    let model = object
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let messages = object
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| "`messages` must be an array".to_owned())?
        .iter()
        .map(parse_message)
        .collect::<Result<Vec<_>, _>>()?;
    let tools = object
        .get("tools")
        .and_then(Value::as_array)
        .map(|tools| tools.iter().filter_map(parse_tool).collect())
        .unwrap_or_default();
    Ok(ChatRequest {
        model,
        messages,
        tools,
    })
}

fn parse_message(value: &Value) -> Result<ChatMessage, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "each message must be a JSON object".to_owned())?;
    let role = object
        .get("role")
        .and_then(Value::as_str)
        .ok_or_else(|| "each message needs a string `role`".to_owned())?
        .to_owned();
    let content = object.get("content").and_then(content_text);
    let images = object
        .get("content")
        .map(content_images)
        .unwrap_or_default();
    let tool_call_id = object
        .get("tool_call_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let tool_calls = object
        .get("tool_calls")
        .and_then(Value::as_array)
        .map(|calls| calls.iter().map(parse_model_call).collect())
        .transpose()?
        .unwrap_or_default();
    Ok(ChatMessage {
        role,
        content,
        images,
        tool_calls,
        tool_call_id,
    })
}

fn parse_model_call(value: &Value) -> Result<ModelToolCall, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "each tool call must be a JSON object".to_owned())?;
    let id = object
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let function = object
        .get("function")
        .and_then(Value::as_object)
        .ok_or_else(|| "each tool call needs a `function` object".to_owned())?;
    let name = function
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| "each tool call needs a string function name".to_owned())?
        .to_owned();
    let arguments = match function.get("arguments") {
        Some(Value::String(arguments)) => arguments.clone(),
        Some(arguments) => arguments.to_string(),
        None => String::new(),
    };
    Ok(ModelToolCall {
        id,
        name,
        arguments,
    })
}

fn parse_tool(value: &Value) -> Option<ToolSpec> {
    let object = value.as_object()?;
    let function = object.get("function")?.as_object()?;
    Some(ToolSpec {
        name: function.get("name")?.as_str()?.to_owned(),
        description: function
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_owned),
        parameters: function
            .get("parameters")
            .cloned()
            .unwrap_or_else(|| json!({})),
    })
}

fn content_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        Value::Array(parts) => {
            let mut text = String::new();
            for part in parts {
                match part {
                    Value::String(part) => text.push_str(part),
                    Value::Object(part) => {
                        if let Some(part) = part.get("text").and_then(Value::as_str) {
                            text.push_str(part);
                        }
                    }
                    _ => {}
                }
            }
            Some(text)
        }
        other => Some(other.to_string()),
    }
}

fn content_images(value: &Value) -> Vec<ImagePart> {
    let Some(parts) = value.as_array() else {
        return Vec::new();
    };
    parts
        .iter()
        .filter_map(|part| {
            let object = part.as_object()?;
            if object.get("type").and_then(Value::as_str) != Some("image_url") {
                return None;
            }
            let image_url = object.get("image_url")?.as_object()?;
            let url = image_url.get("url")?.as_str()?.to_owned();
            let detail = image_url
                .get("detail")
                .and_then(Value::as_str)
                .map(str::to_owned);
            Some(ImagePart { url, detail })
        })
        .collect()
}

fn validate_history(messages: &[ChatMessage]) -> Option<String> {
    let mut pending: Vec<String> = Vec::new();
    for message in messages {
        if message.is_tool() {
            let id = message.tool_call_id.as_deref().unwrap_or_default();
            if let Some(index) = pending.iter().position(|pending| pending == id) {
                pending.remove(index);
            } else {
                return Some(format!(
                    "Invalid parameter: 'tool_call_id' of '{id}' not found in 'tool_calls' of previous message."
                ));
            }
        } else {
            if !pending.is_empty() {
                return Some(missing_tool_results(&pending));
            }
            if message.is_assistant() && !message.tool_calls.is_empty() {
                pending = message
                    .tool_calls
                    .iter()
                    .map(|call| call.id.clone())
                    .collect();
            }
        }
    }
    (!pending.is_empty()).then(|| missing_tool_results(&pending))
}

fn missing_tool_results(pending: &[String]) -> String {
    format!(
        "An assistant message with 'tool_calls' must be followed by tool messages responding to each 'tool_call_id'. The following tool_call_ids did not have response messages: {}",
        pending.join(", ")
    )
}
