//! OpenAI-compatible wire types, request serialization, and error classification.

use base64::Engine as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::types::{ChatMessage, ChatRequest, JsonObject, ModelToolCall, ToolSpec};

/// Maximum number of characters included from an HTTP error body in `LlmError`.
const MAX_ERROR_BODY_CHARS: usize = 512;

#[derive(Serialize)]
pub(crate) struct WireRequest<'a> {
    model: &'a str,
    messages: Vec<WireMessage<'a>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tools: Vec<WireTool<'a>>,
    stream: bool,
    stream_options: StreamOptions,
}

#[derive(Serialize)]
struct StreamOptions {
    include_usage: bool,
}

#[derive(Serialize)]
struct WireMessage<'a> {
    role: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<ContentField<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_content: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_calls: Option<Vec<WireToolCall<'a>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<&'a str>,
}

/// Allows serializing `content: null` explicitly when an assistant message has tool calls and no text.
enum ContentField<'a> {
    Text(&'a str),
    Parts(Vec<WireContentPart<'a>>),
    Null,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireContentPart<'a> {
    Text { text: &'a str },
    ImageUrl { image_url: WireImageUrl },
}

#[derive(Serialize)]
struct WireImageUrl {
    url: String,
}

impl Serialize for ContentField<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Text(s) => serializer.serialize_str(s),
            Self::Parts(parts) => parts.serialize(serializer),
            Self::Null => serializer.serialize_none(),
        }
    }
}

#[derive(Serialize)]
struct WireToolCall<'a> {
    id: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    function: WireFunctionCall<'a>,
}

#[derive(Serialize)]
struct WireFunctionCall<'a> {
    name: &'a str,
    arguments: &'a str,
}

#[derive(Serialize)]
struct WireTool<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    function: WireToolFunction<'a>,
}

#[derive(Serialize)]
struct WireToolFunction<'a> {
    name: &'a str,
    description: &'a str,
    parameters: &'a JsonObject,
}

pub(crate) fn build_request<'a>(
    model: &'a str,
    echo_reasoning: bool,
    request: &'a ChatRequest,
) -> WireRequest<'a> {
    let messages = request
        .messages
        .iter()
        .map(|msg| to_wire_message(msg, echo_reasoning))
        .collect();
    let tools = request.tools.iter().map(to_wire_tool).collect();

    WireRequest {
        model,
        messages,
        tools,
        stream: true,
        stream_options: StreamOptions {
            include_usage: true,
        },
    }
}

fn to_wire_message<'a>(msg: &'a ChatMessage, echo_reasoning: bool) -> WireMessage<'a> {
    match msg {
        ChatMessage::System(text) => WireMessage {
            role: "system",
            content: Some(ContentField::Text(text.as_str())),
            reasoning_content: None,
            tool_calls: None,
            tool_call_id: None,
        },
        ChatMessage::User(text) => WireMessage {
            role: "user",
            content: Some(ContentField::Text(text.as_str())),
            reasoning_content: None,
            tool_calls: None,
            tool_call_id: None,
        },
        ChatMessage::UserParts(user_parts) => {
            let mut parts = Vec::with_capacity(user_parts.len());
            for part in user_parts {
                match part {
                    crate::types::UserContentPart::Text(text) => {
                        parts.push(WireContentPart::Text {
                            text: text.as_str(),
                        });
                    }
                    crate::types::UserContentPart::Image(image) => {
                        let encoded = base64::engine::general_purpose::STANDARD.encode(&image.data);
                        parts.push(WireContentPart::ImageUrl {
                            image_url: WireImageUrl {
                                url: format!("data:{};base64,{encoded}", image.mime_type),
                            },
                        });
                    }
                }
            }
            WireMessage {
                role: "user",
                content: Some(ContentField::Parts(parts)),
                reasoning_content: None,
                tool_calls: None,
                tool_call_id: None,
            }
        }
        ChatMessage::UserImages { text, images } => {
            let mut parts = Vec::with_capacity(1 + images.len());
            parts.push(WireContentPart::Text {
                text: text.as_str(),
            });
            for image in images {
                let encoded = base64::engine::general_purpose::STANDARD.encode(&image.data);
                parts.push(WireContentPart::ImageUrl {
                    image_url: WireImageUrl {
                        url: format!("data:{};base64,{encoded}", image.mime_type),
                    },
                });
            }
            WireMessage {
                role: "user",
                content: Some(ContentField::Parts(parts)),
                reasoning_content: None,
                tool_calls: None,
                tool_call_id: None,
            }
        }
        ChatMessage::Assistant {
            text,
            reasoning,
            calls,
        } => {
            let content = match text {
                Some(t) => Some(ContentField::Text(t.as_str())),
                None => Some(ContentField::Null),
            };
            let reasoning_content = if echo_reasoning {
                reasoning.as_deref()
            } else {
                None
            };
            let tool_calls = if calls.is_empty() {
                None
            } else {
                Some(calls.iter().map(to_wire_tool_call).collect())
            };
            WireMessage {
                role: "assistant",
                content,
                reasoning_content,
                tool_calls,
                tool_call_id: None,
            }
        }
        ChatMessage::Tool { call_id, text } => WireMessage {
            role: "tool",
            content: Some(ContentField::Text(text.as_str())),
            reasoning_content: None,
            tool_calls: None,
            tool_call_id: Some(call_id.as_str()),
        },
    }
}

fn to_wire_tool_call(call: &ModelToolCall) -> WireToolCall<'_> {
    WireToolCall {
        id: call.id.as_str(),
        kind: "function",
        function: WireFunctionCall {
            name: call.name.as_str(),
            arguments: call.arguments.as_str(),
        },
    }
}

fn to_wire_tool(spec: &ToolSpec) -> WireTool<'_> {
    WireTool {
        kind: "function",
        function: WireToolFunction {
            name: spec.wire_name.as_str(),
            description: spec.description.as_str(),
            parameters: &spec.parameters,
        },
    }
}

// ---------------------------------------------------------------- response chunks

/// Lenient representation of an OpenAI-compatible SSE chunk.
/// Every field is optional and unknown fields are ignored.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct StreamChunk {
    #[serde(default)]
    pub choices: Option<Vec<StreamChoice>>,
    #[serde(default)]
    pub usage: Option<StreamUsage>,
    #[serde(default)]
    pub error: Option<Value>,
}

/// Some servers send `-1` when they do not know the index: the same as leaving it out.
fn index_or_none<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
    let index = Option::<i64>::deserialize(deserializer)?;
    Ok(index.and_then(|index| u32::try_from(index).ok()))
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct StreamChoice {
    #[serde(default, deserialize_with = "index_or_none")]
    pub index: Option<u32>,
    #[serde(default)]
    pub delta: Option<StreamDelta>,
    #[serde(default)]
    pub finish_reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct StreamDelta {
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub reasoning_content: Option<String>,
    #[serde(default)]
    pub reasoning: Option<String>,
    #[serde(default)]
    pub tool_calls: Option<Vec<ToolCallDelta>>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct ToolCallDelta {
    #[serde(default, deserialize_with = "index_or_none")]
    pub index: Option<u32>,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub function: Option<FunctionDelta>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct FunctionDelta {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub arguments: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct StreamUsage {
    #[serde(default)]
    pub prompt_tokens: Option<u64>,
    #[serde(default)]
    pub completion_tokens: Option<u64>,
    #[serde(default)]
    pub prompt_tokens_details: Option<PromptTokensDetails>,
    #[serde(default)]
    pub completion_tokens_details: Option<CompletionTokensDetails>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct PromptTokensDetails {
    #[serde(default)]
    pub cached_tokens: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct CompletionTokensDetails {
    #[serde(default)]
    pub reasoning_tokens: Option<u64>,
}

// ---------------------------------------------------------------- error helpers

#[derive(Debug, Deserialize)]
struct ErrorEnvelope {
    error: Option<ErrorBody>,
}

#[derive(Debug, Deserialize)]
struct ErrorBody {
    #[serde(default)]
    code: Option<String>,
    #[serde(rename = "type", default)]
    kind: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

/// Some endpoints quote the request in their errors. Removes the image data.
fn redact_base64(body: &str) -> String {
    // Longer than any ID or token worth reading.
    const MIN_RUN: usize = 100;
    // How PNG, JPEG and WebP data starts, for short or shortened quotes.
    const IMAGE_STARTS: [&str; 3] = ["iVBORw0KGgo", "/9j/", "UklGR"];
    let is_base64 = |c: char| c.is_ascii_alphanumeric() || "+/=-_\\".contains(c);
    let mut out = String::with_capacity(body.len().min(4096));
    let mut rest = body;
    while let Some(start) = rest.find(is_base64) {
        out.push_str(&rest[..start]);
        rest = &rest[start..];
        let len = rest.find(|c| !is_base64(c)).unwrap_or(rest.len());
        let run = &rest[..len];
        if len >= MIN_RUN
            || out.ends_with("base64,")
            || IMAGE_STARTS.iter().any(|start| run.contains(start))
        {
            out.push_str("[data removed]");
        } else {
            out.push_str(run);
        }
        rest = &rest[len..];
    }
    out + rest
}

/// Shortens an error body for inclusion in `LlmError` without cutting mid-char.
pub(crate) fn truncate_body(body: &str) -> String {
    let body = redact_base64(body);
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return "<empty body>".to_owned();
    }
    let mut chars = trimmed.chars();
    let shortened: String = chars.by_ref().take(MAX_ERROR_BODY_CHARS).collect();
    if chars.next().is_some() {
        format!("{shortened}...")
    } else {
        shortened
    }
}

/// Formats an in-stream `error` JSON value cleanly.
pub(crate) fn format_stream_error(val: &Value) -> String {
    if let Some(obj) = val.as_object() {
        let code = obj.get("code").and_then(Value::as_str);
        let kind = obj.get("type").and_then(Value::as_str);
        let msg = obj.get("message").and_then(Value::as_str);
        if let Some(msg) = msg {
            return match code.or(kind) {
                Some(c) => truncate_body(&format!("{c}: {msg}")),
                None => truncate_body(msg),
            };
        }
    }
    if let Some(s) = val.as_str() {
        return truncate_body(s);
    }
    truncate_body(&val.to_string())
}

/// Detects whether an HTTP 400 error body indicates that the conversation exceeds
/// the model's context window.
pub(crate) fn is_context_too_long(body: &str) -> bool {
    if let Ok(env) = serde_json::from_str::<ErrorEnvelope>(body)
        && let Some(err) = env.error
    {
        if err
            .code
            .as_deref()
            .is_some_and(|c| c.eq_ignore_ascii_case("context_length_exceeded"))
        {
            return true;
        }
        if err
            .message
            .as_deref()
            .is_some_and(matches_context_too_long_text)
        {
            return true;
        }
    }
    matches_context_too_long_text(body)
}

fn matches_context_too_long_text(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    const PATTERNS: &[&str] = &[
        "context_length_exceeded",
        "maximum context length",
        "context length exceeded",
        "context window exceeded",
        "exceeds the context window",
        "prompt is too long",
        "input is too long",
        "too many tokens",
        "exceeds the maximum number of tokens",
        "maximum prompt length",
        "token limit exceeded",
    ];
    PATTERNS.iter().any(|p| lower.contains(p))
}

/// Detects whether an HTTP 429 error body indicates exhausted quota or credits
/// (which retrying cannot fix).
pub(crate) fn is_quota_exhausted(body: &str) -> bool {
    if let Ok(env) = serde_json::from_str::<ErrorEnvelope>(body)
        && let Some(err) = env.error
    {
        for field in [err.code.as_deref(), err.kind.as_deref()]
            .into_iter()
            .flatten()
        {
            let lower = field.to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "insufficient_quota"
                    | "credit_balance_exhausted"
                    | "billing_hard_limit_reached"
                    | "quota_exceeded"
            ) {
                return true;
            }
        }
        if err.message.as_deref().is_some_and(matches_quota_text) {
            return true;
        }
    }
    matches_quota_text(body)
}

fn matches_quota_text(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    const PATTERNS: &[&str] = &[
        "insufficient_quota",
        "credit_balance_exhausted",
        "billing_hard_limit_reached",
        "quota_exceeded",
        "exceeded your current quota",
        "quota exceeded",
        "out of credits",
        "credit balance is too low",
        "credit balance exhausted",
        "spend limit",
    ];
    PATTERNS.iter().any(|p| lower.contains(p))
}
