//! JSON-RPC 2.0 wire-format parsing and encoding.

use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

use crate::rpc::error::RpcError;

/// Valid JSON-RPC 2.0 request/response identifier (string or integer).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Id {
    Str(String),
    Int(i64),
    Uint(u64),
}

impl Serialize for Id {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Str(s) => serializer.serialize_str(s),
            Self::Int(i) => serializer.serialize_i64(*i),
            Self::Uint(u) => serializer.serialize_u64(*u),
        }
    }
}

/// A validated incoming JSON-RPC 2.0 message.
#[derive(Debug)]
pub(crate) enum IncomingFrame {
    Request {
        id: Id,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    Response {
        id: Id,
        result: Result<Value, RpcError>,
    },
}

/// Error produced when parsing/validating an incoming text message.
#[derive(Debug)]
pub(crate) struct WireError {
    pub(crate) id: Option<Id>,
    pub(crate) error: RpcError,
}

enum IdField {
    Absent,
    Valid(Id),
    Invalid(&'static str),
}

fn parse_id_field(obj: &mut Map<String, Value>) -> IdField {
    let Some(raw) = obj.remove("id") else {
        return IdField::Absent;
    };
    match raw {
        Value::String(s) => IdField::Valid(Id::Str(s)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                IdField::Valid(Id::Int(i))
            } else if let Some(u) = n.as_u64() {
                IdField::Valid(Id::Uint(u))
            } else {
                IdField::Invalid("id must be a string or integer, not a fractional number")
            }
        }
        Value::Null => IdField::Invalid("id must not be null"),
        Value::Bool(_) | Value::Array(_) | Value::Object(_) => {
            IdField::Invalid("id must be a string or integer")
        }
    }
}

fn parse_rpc_error(val: Value) -> Result<RpcError, &'static str> {
    let Value::Object(mut map) = val else {
        return Err("error must be an object");
    };
    let code = match map.remove("code") {
        Some(Value::Number(n)) => n.as_i64().ok_or("error.code must be an integer")?,
        _ => return Err("error.code must be an integer"),
    };
    let message = match map.remove("message") {
        Some(Value::String(s)) => s,
        _ => return Err("error.message must be a string"),
    };
    let data = map.remove("data");
    Ok(RpcError {
        code,
        message,
        data,
        closes: false,
    })
}

/// Parses and validates a raw JSON-RPC 2.0 text frame.
pub(crate) fn parse_incoming(raw: &str) -> Result<IncomingFrame, WireError> {
    let val: Value = serde_json::from_str(raw).map_err(|_| WireError {
        id: None,
        error: RpcError::parse_error("invalid JSON"),
    })?;

    let mut obj = match val {
        Value::Object(map) => map,
        Value::Array(_) => {
            return Err(WireError {
                id: None,
                error: RpcError::invalid_request("JSON-RPC batches are not supported"),
            });
        }
        _ => {
            return Err(WireError {
                id: None,
                error: RpcError::invalid_request("JSON-RPC message must be an object"),
            });
        }
    };

    let id_field = parse_id_field(&mut obj);
    let reply_id = match &id_field {
        IdField::Valid(id) => Some(id.clone()),
        IdField::Absent | IdField::Invalid(_) => None,
    };

    // Validate jsonrpc == "2.0"
    match obj.remove("jsonrpc") {
        Some(Value::String(ref v)) if v == "2.0" => {}
        _ => {
            return Err(WireError {
                id: reply_id,
                error: RpcError::invalid_request("jsonrpc must be \"2.0\""),
            });
        }
    }

    let has_method = obj.contains_key("method");
    let has_result = obj.contains_key("result");
    let has_error = obj.contains_key("error");

    if has_method {
        if has_result || has_error {
            return Err(WireError {
                id: reply_id,
                error: RpcError::invalid_request(
                    "message cannot contain both method and result/error",
                ),
            });
        }
        let method = match obj.remove("method") {
            Some(Value::String(m)) => m,
            _ => {
                return Err(WireError {
                    id: reply_id,
                    error: RpcError::invalid_request("method must be a string"),
                });
            }
        };
        let params = obj.remove("params").unwrap_or(Value::Null);

        match id_field {
            IdField::Valid(id) => Ok(IncomingFrame::Request { id, method, params }),
            IdField::Absent => Ok(IncomingFrame::Notification { method, params }),
            IdField::Invalid(msg) => Err(WireError {
                id: None,
                error: RpcError::invalid_request(msg),
            }),
        }
    } else {
        // Must be a response: exactly one of result or error, plus a valid id.
        if has_result && has_error {
            return Err(WireError {
                id: reply_id,
                error: RpcError::invalid_request("response cannot contain both result and error"),
            });
        }
        if !has_result && !has_error {
            return Err(WireError {
                id: reply_id,
                error: RpcError::invalid_request(
                    "message must contain either method or result/error",
                ),
            });
        }
        let id = match id_field {
            IdField::Valid(id) => id,
            IdField::Absent => {
                return Err(WireError {
                    id: None,
                    error: RpcError::invalid_request("response must contain an id"),
                });
            }
            IdField::Invalid(msg) => {
                return Err(WireError {
                    id: None,
                    error: RpcError::invalid_request(msg),
                });
            }
        };

        if has_result {
            let result = obj.remove("result").unwrap_or(Value::Null);
            Ok(IncomingFrame::Response {
                id,
                result: Ok(result),
            })
        } else {
            let err_val = obj.remove("error").unwrap_or(Value::Null);
            let rpc_err = parse_rpc_error(err_val).map_err(|msg| WireError {
                id: Some(id.clone()),
                error: RpcError::invalid_request(msg),
            })?;
            Ok(IncomingFrame::Response {
                id,
                result: Err(rpc_err),
            })
        }
    }
}

#[derive(Serialize)]
struct OutgoingRequest<'a> {
    jsonrpc: &'static str,
    id: &'a str,
    method: &'a str,
    #[serde(skip_serializing_if = "Value::is_null")]
    params: Value,
}

#[derive(Serialize)]
struct OutgoingNotification<'a> {
    jsonrpc: &'static str,
    method: &'a str,
    #[serde(skip_serializing_if = "Value::is_null")]
    params: Value,
}

#[derive(Serialize)]
struct OutgoingResult<'a> {
    jsonrpc: &'static str,
    id: &'a Id,
    result: Value,
}

#[derive(Serialize)]
struct OutgoingError<'a> {
    jsonrpc: &'static str,
    id: Option<&'a Id>,
    error: &'a RpcError,
}

pub(crate) fn encode_request(
    id: &str,
    method: &str,
    params: Value,
) -> Result<String, serde_json::Error> {
    serde_json::to_string(&OutgoingRequest {
        jsonrpc: "2.0",
        id,
        method,
        params,
    })
}

pub(crate) fn encode_notification(
    method: &str,
    params: Value,
) -> Result<String, serde_json::Error> {
    serde_json::to_string(&OutgoingNotification {
        jsonrpc: "2.0",
        method,
        params,
    })
}

pub(crate) fn encode_result(id: &Id, result: Value) -> Result<String, serde_json::Error> {
    serde_json::to_string(&OutgoingResult {
        jsonrpc: "2.0",
        id,
        result,
    })
}

pub(crate) fn encode_error(id: Option<&Id>, error: &RpcError) -> String {
    serde_json::to_string(&OutgoingError {
        jsonrpc: "2.0",
        id,
        error,
    })
    .unwrap_or_else(|_| {
        r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"internal error"}}"#
            .to_owned()
    })
}
