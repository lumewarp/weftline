//! Bidirectional JSON-RPC 2.0 over a message transport.
//!
//! # Backpressure and deadlock freedom
//!
//! Incoming requests and notifications are dispatched strictly one at a time in
//! arrival order through a bounded incoming queue ([`Limits::max_incoming_queue`]),
//! while responses to outbound [`Peer::request`] calls are resolved immediately in
//! the reader loop without touching the incoming queue.
//!
//! When the incoming queue is full, the reader **never blocks waiting for the
//! handler** (which would deadlock if the handler itself is awaiting a response
//! from the remote peer). Instead:
//! - Excess incoming requests are immediately answered with protocol error
//!   `overloaded` (`code: -32000`, `data: { "code": "overloaded" }`).
//! - Excess incoming notifications are dropped (JSON-RPC notifications carry no
//!   response).
//!
//! Outbound traffic is split into two bounded queues (each capped at
//! [`Limits::max_outbound_queue`]): a prioritized control lane for responses,
//! outbound requests, and error replies, and a notification lane for
//! [`Peer::notify`] / [`Peer::try_notify`]. A slow or non-reading peer therefore
//! cannot grow memory unboundedly and cannot starve control responses with
//! notifications.

mod connection;
mod error;
mod peer;
mod wire;

use async_trait::async_trait;
use serde_json::Value;

pub use connection::{Connection, connection, serve};
pub use error::{CallError, Closed, RpcError, TransportError, TryNotifyError};
pub use peer::Peer;

/// One text message each way.
pub trait Transport: Send + 'static {
    type Sink: futures_util::Sink<String, Error = TransportError> + Send + Unpin;
    type Stream: futures_util::Stream<Item = Result<String, TransportError>> + Send + Unpin;

    fn split(self) -> (Self::Sink, Self::Stream);
}

/// Application handler for incoming JSON-RPC requests and notifications.
#[async_trait]
pub trait Handler: Send + Sync {
    async fn request(&self, peer: &Peer, method: &str, params: Value) -> Result<Value, RpcError>;
    async fn notification(&self, peer: &Peer, method: &str, params: Value);
}

/// Bounds applied to a single JSON-RPC connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Maximum number of incoming requests/notifications queued for the handler.
    pub max_incoming_queue: usize,
    /// Maximum number of outbound frames buffered per lane (control and notification).
    pub max_outbound_queue: usize,
    /// Maximum number of concurrent in-flight outbound requests awaiting a response.
    pub max_pending_requests: usize,
    /// Maximum number of consecutive malformed messages before closing the connection.
    pub max_bad_messages: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_incoming_queue: 64,
            max_outbound_queue: 128,
            max_pending_requests: 64,
            max_bad_messages: 10,
        }
    }
}

/// Why a JSON-RPC connection terminated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndReason {
    /// The remote peer closed the transport cleanly.
    Eof,
    /// [`Peer::close`] was called locally.
    Closed,
    /// The external [`tokio_util::sync::CancellationToken`] was cancelled.
    Cancelled,
    /// The transport returned a read or write error.
    TransportError(TransportError),
    /// The remote peer sent [`Limits::max_bad_messages`] malformed messages in a row.
    TooManyBadMessages,
    /// A handler answered with [`RpcError::and_close`].
    Refused,
}
