//! Outbound [`Peer`] handle and pending request tracking.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::rpc::error::{CallError, Closed, RpcError, TryNotifyError};
use crate::rpc::wire::{self, Id};

const OUTBOUND_ID_PREFIX: &str = "rpc-";

pub(crate) struct PendingState {
    pub(crate) closed: bool,
    pub(crate) map: HashMap<String, oneshot::Sender<Result<Value, RpcError>>>,
}

pub(crate) struct PeerState {
    pub(crate) control_tx: mpsc::Sender<String>,
    pub(crate) notify_tx: mpsc::Sender<String>,
    pub(crate) pending: Mutex<PendingState>,
    pub(crate) max_pending_requests: usize,
    pub(crate) next_id: AtomicU64,
    /// Cancelled when `Peer::close()` is called.
    pub(crate) peer_close: CancellationToken,
    /// Cancelled as soon as the connection begins closing (for any reason).
    pub(crate) closing: CancellationToken,
    /// Cancelled once the connection task has fully exited (or been dropped).
    pub(crate) done: CancellationToken,
}

impl PeerState {
    pub(crate) fn new(
        control_tx: mpsc::Sender<String>,
        notify_tx: mpsc::Sender<String>,
        max_pending_requests: usize,
    ) -> Self {
        Self {
            control_tx,
            notify_tx,
            pending: Mutex::new(PendingState {
                closed: false,
                map: HashMap::new(),
            }),
            max_pending_requests,
            next_id: AtomicU64::new(1),
            peer_close: CancellationToken::new(),
            closing: CancellationToken::new(),
            done: CancellationToken::new(),
        }
    }

    pub(crate) fn close_and_fail_pending(&self) {
        self.closing.cancel();
        let mut pending = self.pending.lock().expect("pending lock poisoned");
        pending.closed = true;
        pending.map.clear();
    }

    pub(crate) fn resolve_response(&self, id: &Id, result: Result<Value, RpcError>) {
        let Id::Str(key) = id else {
            tracing::debug!("ignoring response with non-string id");
            return;
        };
        let sender = {
            let mut pending = self.pending.lock().expect("pending lock poisoned");
            pending.map.remove(key)
        };
        if let Some(tx) = sender {
            let _ = tx.send(result);
        } else {
            tracing::debug!(id = %key, "ignoring late or unknown rpc response");
        }
    }
}

struct PendingGuard {
    state: Arc<PeerState>,
    id: Option<String>,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            let mut pending = self.state.pending.lock().expect("pending lock poisoned");
            pending.map.remove(&id);
        }
    }
}

/// Cloneable handle for sending requests and notifications to the remote peer.
#[derive(Clone)]
pub struct Peer {
    pub(crate) state: Arc<PeerState>,
}

impl std::fmt::Debug for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Peer")
            .field("pending", &self.pending_count())
            .field("closed", &self.state.done.is_cancelled())
            .finish()
    }
}

impl Peer {
    pub(crate) fn new(state: Arc<PeerState>) -> Self {
        Self { state }
    }

    /// Sends a JSON-RPC request and awaits the correlated response up to `timeout`.
    ///
    /// Timeout, dropping the returned future, or closing the connection each remove
    /// the pending entry immediately.
    pub async fn request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CallError> {
        let (id, rx) = {
            let mut pending = self.state.pending.lock().expect("pending lock poisoned");
            if pending.closed {
                return Err(CallError::Closed);
            }
            if pending.map.len() >= self.state.max_pending_requests {
                return Err(CallError::TooManyPending);
            }
            let seq = self.state.next_id.fetch_add(1, Ordering::Relaxed);
            let id = format!("{OUTBOUND_ID_PREFIX}{seq}");
            let (tx, rx) = oneshot::channel();
            pending.map.insert(id.clone(), tx);
            (id, rx)
        };

        let _guard = PendingGuard {
            state: Arc::clone(&self.state),
            id: Some(id.clone()),
        };

        let frame = wire::encode_request(&id, method, params)
            .map_err(|e| CallError::Serialize(e.to_string()))?;

        let fut = async {
            tokio::select! {
                biased;
                _ = self.state.closing.cancelled() => return Err(CallError::Closed),
                res = self.state.control_tx.send(frame) => {
                    if res.is_err() {
                        return Err(CallError::Closed);
                    }
                }
            }
            match rx.await {
                Ok(Ok(val)) => Ok(val),
                Ok(Err(rpc_err)) => Err(CallError::Rpc(rpc_err)),
                Err(_) => Err(CallError::Closed),
            }
        };

        match tokio::time::timeout(timeout, fut).await {
            Ok(res) => res,
            Err(_) => Err(CallError::Timeout),
        }
    }

    /// Sends a JSON-RPC notification, waiting for space in the bounded outbound queue.
    pub async fn notify(&self, method: &str, params: Value) -> Result<(), Closed> {
        if self.state.closing.is_cancelled() {
            return Err(Closed);
        }
        let frame = wire::encode_notification(method, params).map_err(|_| Closed)?;
        tokio::select! {
            biased;
            _ = self.state.closing.cancelled() => Err(Closed),
            res = self.state.notify_tx.send(frame) => res.map_err(|_| Closed),
        }
    }

    /// Attempts to enqueue a JSON-RPC notification without waiting.
    pub fn try_notify(&self, method: &str, params: Value) -> Result<(), TryNotifyError> {
        if self.state.closing.is_cancelled() {
            return Err(TryNotifyError::Closed);
        }
        let frame =
            wire::encode_notification(method, params).map_err(|_| TryNotifyError::Closed)?;
        match self.state.notify_tx.try_send(frame) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(TryNotifyError::Full),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(TryNotifyError::Closed),
        }
    }

    /// Initiates a local close of the connection and fails all pending outbound requests.
    pub fn close(&self) {
        self.state.peer_close.cancel();
        self.state.close_and_fail_pending();
    }

    /// Resolves once the connection has terminated.
    pub async fn closed(&self) {
        self.state.done.cancelled().await;
    }

    /// Returns the number of currently in-flight outbound requests awaiting a response.
    pub fn pending_count(&self) -> usize {
        self.state
            .pending
            .lock()
            .expect("pending lock poisoned")
            .map
            .len()
    }
}
