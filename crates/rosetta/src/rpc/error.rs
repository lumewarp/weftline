//! Error types for the JSON-RPC 2.0 transport and peer API.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

/// Error returned by a [`Transport`](crate::rpc::Transport) sink or stream.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("transport error: {message}")]
pub struct TransportError {
    message: String,
}

impl TransportError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl From<String> for TransportError {
    fn from(message: String) -> Self {
        Self { message }
    }
}

impl From<&str> for TransportError {
    fn from(message: &str) -> Self {
        Self {
            message: message.to_owned(),
        }
    }
}

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("rpc error {code}: {message}")]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(skip)]
    pub(crate) closes: bool,
}

impl RpcError {
    pub const PARSE_ERROR: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL_ERROR: i64 = -32603;
    pub const PROTOCOL_ERROR: i64 = -32000;

    pub fn new(code: i64, message: impl Into<String>, data: Option<Value>) -> Self {
        Self {
            code,
            message: message.into(),
            data,
            closes: false,
        }
    }

    /// Returned from [`Handler::request`](crate::rpc::Handler::request), ends
    /// the connection once this error has been sent.
    pub fn and_close(mut self) -> Self {
        self.closes = true;
        self
    }

    /// `-32700` Parse error.
    pub fn parse_error(message: impl Into<String>) -> Self {
        Self::new(Self::PARSE_ERROR, message, None)
    }

    /// `-32600` Invalid Request.
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(Self::INVALID_REQUEST, message, None)
    }

    /// `-32601` Method not found.
    pub fn method_not_found(message: impl Into<String>) -> Self {
        Self::new(Self::METHOD_NOT_FOUND, message, None)
    }

    /// `-32602` Invalid params.
    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(Self::INVALID_PARAMS, message, None)
    }

    /// `-32603` Internal error.
    pub fn internal_error(message: impl Into<String>) -> Self {
        Self::new(Self::INTERNAL_ERROR, message, None)
    }

    /// Protocol-level error: JSON-RPC code `-32000` with `data: { "code": code }`.
    pub fn protocol(code: &str, message: impl Into<String>) -> Self {
        Self::new(Self::PROTOCOL_ERROR, message, Some(json!({ "code": code })))
    }

    /// Extracts `data.code` when this is a `-32000` protocol error.
    pub fn protocol_code(&self) -> Option<&str> {
        if self.code != Self::PROTOCOL_ERROR {
            return None;
        }
        self.data
            .as_ref()
            .and_then(|d| d.get("code"))
            .and_then(Value::as_str)
    }
}

/// Error returned by [`Peer::request`](crate::rpc::Peer::request).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CallError {
    /// The remote peer returned a JSON-RPC error response.
    #[error(transparent)]
    Rpc(#[from] RpcError),
    /// The request timed out before a response arrived.
    #[error("rpc request timed out")]
    Timeout,
    /// The connection closed before a response arrived.
    #[error("rpc connection closed")]
    Closed,
    /// Too many outbound requests are already in flight.
    #[error("too many pending outbound rpc requests")]
    TooManyPending,
    /// Failed to serialize the outbound request.
    #[error("failed to serialize rpc request: {0}")]
    Serialize(String),
}

/// Error returned by [`Peer::notify`](crate::rpc::Peer::notify) when the connection is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("rpc connection closed")]
pub struct Closed;

/// Error returned by [`Peer::try_notify`](crate::rpc::Peer::try_notify).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TryNotifyError {
    /// The outbound notification queue is full.
    #[error("outbound queue is full")]
    Full,
    /// The connection is closed.
    #[error("rpc connection closed")]
    Closed,
}
