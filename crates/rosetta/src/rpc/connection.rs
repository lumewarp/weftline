//! Bidirectional JSON-RPC 2.0 connection driver.

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::rpc::error::RpcError;
use crate::rpc::peer::{Peer, PeerState};
use crate::rpc::wire::{self, Id, IncomingFrame};
use crate::rpc::{EndReason, Handler, Limits, Transport};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

enum IncomingWork {
    Request {
        id: Id,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
}

struct ConnectionInner<T, H> {
    transport: T,
    handler: Arc<H>,
    limits: Limits,
    cancel: CancellationToken,
    peer: Peer,
    control_rx: mpsc::Receiver<String>,
    notify_rx: mpsc::Receiver<String>,
}

/// A constructed JSON-RPC 2.0 connection ready to be driven with [`Connection::run`].
///
/// Created by [`connection`](crate::rpc::connection) so the caller can obtain a [`Peer`]
/// handle before starting the connection loop.
pub struct Connection<T, H> {
    inner: Option<ConnectionInner<T, H>>,
    state: Arc<PeerState>,
}

impl<T, H> Drop for Connection<T, H> {
    fn drop(&mut self) {
        self.state.close_and_fail_pending();
        self.state.done.cancel();
    }
}

struct RunCleanup(Arc<PeerState>);

impl Drop for RunCleanup {
    fn drop(&mut self) {
        self.0.close_and_fail_pending();
        self.0.done.cancel();
    }
}

/// Constructs a `(Peer, Connection)` pair so the caller can use `Peer` before
/// [`Connection::run`] finishes.
pub fn connection<T: Transport, H: Handler>(
    transport: T,
    handler: Arc<H>,
    limits: Limits,
    cancel: CancellationToken,
) -> (Peer, Connection<T, H>) {
    let outbound_cap = limits.max_outbound_queue.max(1);
    let (control_tx, control_rx) = mpsc::channel(outbound_cap);
    let (notify_tx, notify_rx) = mpsc::channel(outbound_cap);

    let state = Arc::new(PeerState::new(
        control_tx,
        notify_tx,
        limits.max_pending_requests,
    ));
    let peer = Peer::new(Arc::clone(&state));
    let conn = Connection {
        inner: Some(ConnectionInner {
            transport,
            handler,
            limits,
            cancel,
            peer: peer.clone(),
            control_rx,
            notify_rx,
        }),
        state,
    };
    (peer, conn)
}

/// Runs a bidirectional JSON-RPC 2.0 connection until the transport ends,
/// `peer.close()` is called, `cancel` fires, or too many consecutive bad messages arrive.
pub async fn serve<T: Transport, H: Handler>(
    transport: T,
    handler: Arc<H>,
    limits: Limits,
    cancel: CancellationToken,
) -> EndReason {
    let (_peer, conn) = connection(transport, handler, limits, cancel);
    conn.run().await
}

fn trigger_stop(
    reason: &Mutex<Option<EndReason>>,
    state: &PeerState,
    stop: &CancellationToken,
    end: EndReason,
) {
    let mut guard = reason.lock().expect("reason lock poisoned");
    if guard.is_none() {
        *guard = Some(end);
    }
    drop(guard);
    state.close_and_fail_pending();
    stop.cancel();
}

async fn send_control(
    control_tx: &mpsc::Sender<String>,
    stop: &CancellationToken,
    frame: String,
) -> bool {
    tokio::select! {
        biased;
        _ = stop.cancelled() => false,
        res = control_tx.send(frame) => res.is_ok(),
    }
}

impl<T: Transport, H: Handler> Connection<T, H> {
    /// Drives the connection until it terminates and returns the [`EndReason`].
    pub async fn run(mut self) -> EndReason {
        let inner = self
            .inner
            .take()
            .expect("Connection::run called more than once");
        let state = Arc::clone(&self.state);
        let _cleanup = RunCleanup(Arc::clone(&state));

        if inner.cancel.is_cancelled() {
            return EndReason::Cancelled;
        }
        if state.peer_close.is_cancelled() {
            return EndReason::Closed;
        }

        let ConnectionInner {
            transport,
            handler,
            limits,
            cancel,
            peer,
            mut control_rx,
            mut notify_rx,
        } = inner;

        let (mut sink, mut stream) = transport.split();
        let (incoming_tx, mut incoming_rx) =
            mpsc::channel::<IncomingWork>(limits.max_incoming_queue.max(1));

        let stop = CancellationToken::new();
        let reason: Mutex<Option<EndReason>> = Mutex::new(None);

        let watcher_fut = async {
            tokio::select! {
                _ = stop.cancelled() => {}
                _ = cancel.cancelled() => {
                    trigger_stop(&reason, &state, &stop, EndReason::Cancelled);
                }
                _ = state.peer_close.cancelled() => {
                    trigger_stop(&reason, &state, &stop, EndReason::Closed);
                }
            }
        };

        let reader_fut = async {
            let mut bad_streak: usize = 0;
            loop {
                let next = tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    item = stream.next() => item,
                };
                let raw = match next {
                    Some(Ok(text)) => text,
                    Some(Err(err)) => {
                        trigger_stop(&reason, &state, &stop, EndReason::TransportError(err));
                        break;
                    }
                    None => {
                        trigger_stop(&reason, &state, &stop, EndReason::Eof);
                        break;
                    }
                };

                match wire::parse_incoming(&raw) {
                    Ok(IncomingFrame::Response { id, result }) => {
                        bad_streak = 0;
                        state.resolve_response(&id, result);
                    }
                    Ok(IncomingFrame::Request { id, method, params }) => {
                        bad_streak = 0;
                        match incoming_tx.try_send(IncomingWork::Request { id, method, params }) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(IncomingWork::Request {
                                id,
                                method,
                                ..
                            })) => {
                                tracing::warn!(
                                    method = %method,
                                    "incoming rpc request queue full; rejecting request"
                                );
                                let err = RpcError::protocol(
                                    "overloaded",
                                    "incoming request queue is full",
                                );
                                let frame = wire::encode_error(Some(&id), &err);
                                if !send_control(&state.control_tx, &stop, frame).await {
                                    break;
                                }
                            }
                            Err(mpsc::error::TrySendError::Full(IncomingWork::Notification {
                                ..
                            })) => {}
                            Err(mpsc::error::TrySendError::Closed(_)) => break,
                        }
                    }
                    Ok(IncomingFrame::Notification { method, params }) => {
                        bad_streak = 0;
                        match incoming_tx.try_send(IncomingWork::Notification { method, params }) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(IncomingWork::Notification {
                                method,
                                ..
                            })) => {
                                tracing::warn!(
                                    method = %method,
                                    "incoming rpc queue full; dropping notification"
                                );
                            }
                            Err(mpsc::error::TrySendError::Full(IncomingWork::Request {
                                ..
                            })) => {}
                            Err(mpsc::error::TrySendError::Closed(_)) => break,
                        }
                    }
                    Err(wire_err) => {
                        bad_streak += 1;
                        tracing::debug!(
                            code = wire_err.error.code,
                            bad_streak,
                            "received malformed rpc message"
                        );
                        let frame = wire::encode_error(wire_err.id.as_ref(), &wire_err.error);
                        if bad_streak >= limits.max_bad_messages {
                            let _ = state.control_tx.try_send(frame);
                            trigger_stop(&reason, &state, &stop, EndReason::TooManyBadMessages);
                            break;
                        }
                        if !send_control(&state.control_tx, &stop, frame).await {
                            break;
                        }
                    }
                }
            }
            drop(incoming_tx);
        };

        let handler_fut = async {
            loop {
                let work = tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    item = incoming_rx.recv() => match item {
                        Some(w) => w,
                        None => break,
                    },
                };

                match work {
                    IncomingWork::Request { id, method, params } => {
                        let outcome = tokio::select! {
                            biased;
                            _ = stop.cancelled() => break,
                            res = AssertUnwindSafe(handler.request(&peer, &method, params)).catch_unwind() => res,
                        };
                        let closes = matches!(&outcome, Ok(Err(err)) if err.closes);
                        let frame = match outcome {
                            Ok(Ok(val)) => match wire::encode_result(&id, val) {
                                Ok(s) => s,
                                Err(_) => wire::encode_error(
                                    Some(&id),
                                    &RpcError::protocol("internal", "failed to serialize response"),
                                ),
                            },
                            Ok(Err(err)) => wire::encode_error(Some(&id), &err),
                            Err(_panic) => {
                                tracing::error!(method = %method, "rpc request handler panicked");
                                wire::encode_error(
                                    Some(&id),
                                    &RpcError::protocol("internal", "internal error"),
                                )
                            }
                        };
                        if !send_control(&state.control_tx, &stop, frame).await {
                            break;
                        }
                        if closes {
                            // No await since the frame was queued, so the writer
                            // still finds it when it drains the queue below.
                            trigger_stop(&reason, &state, &stop, EndReason::Refused);
                            break;
                        }
                    }
                    IncomingWork::Notification { method, params } => {
                        let outcome = tokio::select! {
                            biased;
                            _ = stop.cancelled() => break,
                            res = AssertUnwindSafe(handler.notification(&peer, &method, params)).catch_unwind() => res,
                        };
                        if outcome.is_err() {
                            tracing::error!(
                                method = %method,
                                "rpc notification handler panicked"
                            );
                        }
                    }
                }
            }
        };

        let writer_fut = async {
            loop {
                let frame = tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    item = control_rx.recv() => match item {
                        Some(f) => f,
                        None => break,
                    },
                    item = notify_rx.recv() => match item {
                        Some(f) => f,
                        None => break,
                    },
                };
                let send_res = tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    res = sink.send(frame) => res,
                };
                if let Err(err) = send_res {
                    trigger_stop(&reason, &state, &stop, EndReason::TransportError(err));
                    break;
                }
            }

            let flush = matches!(
                *reason.lock().expect("reason lock poisoned"),
                Some(EndReason::TooManyBadMessages | EndReason::Refused)
            );
            if flush {
                while let Ok(frame) = control_rx.try_recv() {
                    let res = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = state.peer_close.cancelled() => break,
                        res = sink.send(frame) => res,
                    };
                    if res.is_err() {
                        break;
                    }
                }
            }
            // Lets the transport say goodbye, but never waits for a dead peer.
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, sink.close()).await;
        };

        tokio::join!(watcher_fut, reader_fut, handler_fut, writer_fut);

        reason
            .lock()
            .expect("reason lock poisoned")
            .take()
            .unwrap_or(EndReason::Eof)
    }
}
