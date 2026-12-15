//! Shared request parsing, validation, canonical fingerprinting, and error mapping.

use std::collections::BTreeMap;

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::ports::ApiError;
use crate::rpc::RpcError;
use crate::settings::{PluginSettings, Settings};
use crate::types::{
    BlobId, Context, ContextKey, ContextValue, InputPart, MAX_REQUEST_IMAGES, NewRun, WhenBusy,
};

/// Error produced when parsing or validating a plugin request.
#[derive(Debug, Clone)]
pub(crate) enum ValidationError {
    /// Malformed or mistyped parameters (`-32602` on RPC, `400 invalid` on HTTP).
    Params(String),
    /// Content rule violation or reserved feature (`invalid` on RPC, `400 invalid` on HTTP).
    Invalid(String),
    /// Referenced agent does not exist or is not allowed for this plugin (`not_found` / `404`).
    NotFound(String),
}

impl ValidationError {
    pub(crate) fn into_rpc_error(self) -> RpcError {
        match self {
            Self::Params(msg) => RpcError::invalid_params(msg),
            Self::Invalid(msg) => RpcError::protocol("invalid", msg),
            Self::NotFound(msg) => RpcError::protocol("not_found", msg),
        }
    }

    pub(crate) fn into_http_response(self) -> Response {
        match self {
            Self::Params(msg) | Self::Invalid(msg) => {
                http_error(StatusCode::BAD_REQUEST, "invalid", msg)
            }
            Self::NotFound(msg) => http_error(StatusCode::NOT_FOUND, "not_found", msg),
        }
    }
}

pub(crate) fn http_error(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({
            "error": {
                "code": code,
                "message": message.into(),
            }
        })),
    )
        .into_response()
}

pub(crate) fn api_error_to_rpc(err: ApiError) -> RpcError {
    let code = match err {
        ApiError::NotFound => "not_found",
        ApiError::Invalid(_) => "invalid",
        ApiError::Conflict => "conflict",
        ApiError::Busy => "busy",
        ApiError::Overloaded => "overloaded",
        ApiError::AlreadyResolved => "already_resolved",
        ApiError::Internal => "internal",
    };
    RpcError::protocol(code, err.to_string())
}

pub(crate) fn api_error_to_http(err: ApiError) -> Response {
    let (status, code) = match err {
        ApiError::NotFound => (StatusCode::NOT_FOUND, "not_found"),
        ApiError::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid"),
        ApiError::Conflict => (StatusCode::CONFLICT, "conflict"),
        ApiError::Busy => (StatusCode::CONFLICT, "busy"),
        ApiError::Overloaded => (StatusCode::TOO_MANY_REQUESTS, "overloaded"),
        ApiError::AlreadyResolved => (StatusCode::CONFLICT, "already_resolved"),
        ApiError::Internal => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
    };
    http_error(status, code, err.to_string())
}

/// Validates a protocol identifier (`request_id`, `session`, subscription `name`):
/// 1 to 256 characters, no control characters.
pub(crate) fn validate_identifier(field: &str, value: &str) -> Result<(), ValidationError> {
    let len = value.chars().count();
    if len == 0 || len > 256 {
        return Err(ValidationError::Invalid(format!(
            "{field} must be 1 to 256 characters"
        )));
    }
    if value.chars().any(char::is_control) {
        return Err(ValidationError::Invalid(format!(
            "{field} must not contain control characters"
        )));
    }
    Ok(())
}

/// Canonical JSON serialization with recursively sorted object keys.
pub(crate) fn canonical_json(value: &Value) -> String {
    let normalized = sort_value_keys(value);
    serde_json::to_string(&normalized).expect("serde_json::Value always serializes")
}

fn sort_value_keys(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<&String, Value> =
                map.iter().map(|(k, v)| (k, sort_value_keys(v))).collect();
            let mut out = serde_json::Map::with_capacity(sorted.len());
            for (k, v) in sorted {
                out.insert(k.clone(), v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(sort_value_keys).collect()),
        other => other.clone(),
    }
}

/// Shared parse-and-validate function for `run.start` (WebSocket) and `POST /v1/runs` (HTTP).
pub(crate) fn parse_and_validate_new_run(
    plugin_name: &str,
    plugin: &PluginSettings,
    settings: &Settings,
    raw: Value,
) -> Result<NewRun, ValidationError> {
    let obj = match raw {
        Value::Object(map) => map,
        _ => {
            return Err(ValidationError::Params(
                "run.start params must be a JSON object".into(),
            ));
        }
    };

    // Fingerprint: canonical JSON of the fields as the plugin sent them, without `request_id`.
    let mut fp_obj = obj.clone();
    fp_obj.remove("request_id");
    let fingerprint = canonical_json(&Value::Object(fp_obj));

    // `agent` (required string)
    let agent = match obj.get("agent") {
        Some(Value::String(s)) => s.clone(),
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'agent' must be a string".into(),
            ));
        }
        None => {
            return Err(ValidationError::Params(
                "missing required field 'agent'".into(),
            ));
        }
    };

    // `request_id` (required string)
    let request_id = match obj.get("request_id") {
        Some(Value::String(s)) => s.clone(),
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'request_id' must be a string".into(),
            ));
        }
        None => {
            return Err(ValidationError::Params(
                "missing required field 'request_id'".into(),
            ));
        }
    };

    // `session` (optional string)
    let session = match obj.get("session") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'session' must be a string".into(),
            ));
        }
    };

    // `input` (required array of parts)
    let raw_input = match obj.get("input") {
        Some(Value::Array(arr)) => arr,
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'input' must be an array".into(),
            ));
        }
        None => {
            return Err(ValidationError::Params(
                "missing required field 'input'".into(),
            ));
        }
    };

    let mut input = Vec::with_capacity(raw_input.len());
    let mut image_count = 0usize;
    for (idx, item) in raw_input.iter().enumerate() {
        let part_obj = item.as_object().ok_or_else(|| {
            ValidationError::Params(format!("input[{idx}] must be a JSON object"))
        })?;
        let part_type = part_obj
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                ValidationError::Params(format!("input[{idx}].type must be a string"))
            })?;
        match part_type {
            "text" => {
                let text = part_obj
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        ValidationError::Params(format!("input[{idx}].text must be a string"))
                    })?;
                input.push(InputPart::Text {
                    text: text.to_owned(),
                });
            }
            "image" => {
                let blob_id = part_obj
                    .get("blob_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        ValidationError::Params(format!("input[{idx}].blob_id must be a string"))
                    })?;
                if blob_id.is_empty() {
                    return Err(ValidationError::Invalid(format!(
                        "input[{idx}].blob_id must not be empty"
                    )));
                }
                image_count += 1;
                input.push(InputPart::Image {
                    blob_id: BlobId(blob_id.to_owned()),
                });
            }
            other => {
                return Err(ValidationError::Invalid(format!(
                    "unsupported input type '{other}'"
                )));
            }
        }
    }

    // `context` (optional object)
    let mut context = Context::new();
    match obj.get("context") {
        None | Some(Value::Null) => {}
        Some(Value::Object(map)) => {
            for (k, v) in map {
                if !is_valid_context_key(k) {
                    return Err(ValidationError::Invalid(format!(
                        "invalid context key '{k}': must match [A-Za-z0-9_-]{{1,64}}"
                    )));
                }
                let cv = match v {
                    Value::Bool(b) => ContextValue::Bool(*b),
                    Value::String(s) => ContextValue::Text(s.clone()),
                    Value::Number(n) => {
                        if let Some(i) = n.as_i64() {
                            ContextValue::Int(i)
                        } else {
                            return Err(ValidationError::Invalid(format!(
                                "context key '{k}' value must be a string, 64-bit integer, or boolean"
                            )));
                        }
                    }
                    Value::Null | Value::Array(_) | Value::Object(_) => {
                        return Err(ValidationError::Invalid(format!(
                            "context key '{k}' value must be a string, 64-bit integer, or boolean"
                        )));
                    }
                };
                context.insert(ContextKey::new(plugin_name, k), cv);
            }
        }
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'context' must be a JSON object".into(),
            ));
        }
    }

    // `metadata` (optional arbitrary JSON value; null treated as absent)
    let metadata = match obj.get("metadata") {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.clone()),
    };

    // `when_busy` (optional string, defaults to "queue")
    let when_busy = match obj.get("when_busy") {
        None | Some(Value::Null) => WhenBusy::Queue,
        Some(Value::String(s)) => match s.as_str() {
            "queue" => WhenBusy::Queue,
            "reject" => WhenBusy::Reject,
            "steer" => WhenBusy::Steer,
            other => {
                return Err(ValidationError::Invalid(format!(
                    "invalid when_busy value '{other}'"
                )));
            }
        },
        Some(_) => {
            return Err(ValidationError::Params(
                "field 'when_busy' must be a string".into(),
            ));
        }
    };

    // Content rules
    validate_identifier("request_id", &request_id)?;
    if let Some(sess) = &session {
        validate_identifier("session", sess)?;
    }

    if image_count > MAX_REQUEST_IMAGES {
        return Err(ValidationError::Invalid(format!(
            "input may contain at most {MAX_REQUEST_IMAGES} image parts"
        )));
    }

    let has_non_blank_text = input
        .iter()
        .any(|part| matches!(part, InputPart::Text { text } if !text.trim().is_empty()));
    if !has_non_blank_text && image_count == 0 {
        return Err(ValidationError::Invalid(
            "input must contain at least one non-blank text part or image part".into(),
        ));
    }

    // Agent existence & plugin authorization -> `not_found`
    if !settings.agents.contains_key(&agent) || !plugin.agents.contains(&agent) {
        return Err(ValidationError::NotFound(format!(
            "agent '{agent}' not found"
        )));
    }

    Ok(NewRun {
        plugin: plugin_name.to_owned(),
        agent,
        session,
        request_id,
        fingerprint,
        input,
        context,
        metadata,
        when_busy,
    })
}

fn is_valid_context_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 64
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
