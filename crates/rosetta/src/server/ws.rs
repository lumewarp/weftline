//! WebSocket [`Transport`](crate::rpc::Transport) over axum's [`WebSocket`].
//!
//! Enforces:
//! - Text frames only (binary frames close the connection).
//! - Periodic `Ping` every 30 s.
//! - Drop connections silent for 90 s or not reading for 90 s.
//! - Proper WebSocket `CloseFrame` on shutdown or local close.

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket};
use futures_util::{FutureExt, Sink, SinkExt, Stream, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use crate::rpc::{Transport, TransportError};

pub(crate) const PING_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const IDLE_TIMEOUT: Duration = Duration::from_secs(90);
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(90);
const CLOSE_SEND_TIMEOUT: Duration = Duration::from_secs(1);
const CHANNEL_CAP: usize = 32;

#[derive(Clone, Debug)]
struct CloseReason {
    code: u16,
    reason: &'static str,
}

impl Default for CloseReason {
    fn default() -> Self {
        Self {
            code: 1000,
            reason: "",
        }
    }
}

pub(crate) struct WsTransport {
    sink: WsSink,
    stream: WsStream,
}

impl WsTransport {
    pub(crate) fn new(socket: WebSocket, shutdown: CancellationToken) -> Self {
        let (outbound_tx, outbound_rx) = mpsc::channel::<String>(CHANNEL_CAP);
        let (inbound_tx, inbound_rx) = mpsc::channel::<Result<String, TransportError>>(CHANNEL_CAP);
        let (writer_done_tx, writer_done_rx) = oneshot::channel::<()>();

        let close_reason = Arc::new(Mutex::new(CloseReason::default()));
        let stop = CancellationToken::new();

        tokio::spawn(run_ws_io(
            socket,
            outbound_rx,
            inbound_tx,
            writer_done_tx,
            close_reason,
            stop,
            shutdown,
        ));

        Self {
            sink: WsSink {
                tx: Some(outbound_tx),
                pending_send: None,
                writer_done: Some(writer_done_rx),
            },
            stream: WsStream { rx: inbound_rx },
        }
    }
}

impl Transport for WsTransport {
    type Sink = WsSink;
    type Stream = WsStream;

    fn split(self) -> (Self::Sink, Self::Stream) {
        (self.sink, self.stream)
    }
}

async fn run_ws_io(
    socket: WebSocket,
    mut outbound_rx: mpsc::Receiver<String>,
    inbound_tx: mpsc::Sender<Result<String, TransportError>>,
    writer_done_tx: oneshot::Sender<()>,
    close_reason: Arc<Mutex<CloseReason>>,
    stop: CancellationToken,
    shutdown: CancellationToken,
) {
    let (mut ws_sink, mut ws_stream) = socket.split();

    let stop_reader = stop.clone();
    let close_reason_reader = Arc::clone(&close_reason);
    let reader_fut = async move {
        let mut last_activity = Instant::now();
        loop {
            let idle_deadline = last_activity + IDLE_TIMEOUT;
            let next = tokio::select! {
                biased;
                _ = stop_reader.cancelled() => break,
                _ = tokio::time::sleep_until(idle_deadline) => {
                    let _ = inbound_tx.try_send(Err(TransportError::new("connection idle timeout")));
                    stop_reader.cancel();
                    break;
                }
                item = ws_stream.next() => item,
            };

            match next {
                Some(Ok(Message::Text(text))) => {
                    last_activity = Instant::now();
                    let send_res = tokio::select! {
                        biased;
                        _ = stop_reader.cancelled() => break,
                        res = inbound_tx.send(Ok(text.to_string())) => res,
                    };
                    if send_res.is_err() {
                        break;
                    }
                }
                Some(Ok(Message::Pong(_))) | Some(Ok(Message::Ping(_))) => {
                    last_activity = Instant::now();
                }
                Some(Ok(Message::Binary(_))) => {
                    {
                        let mut guard = close_reason_reader
                            .lock()
                            .expect("close_reason lock poisoned");
                        *guard = CloseReason {
                            code: 1003,
                            reason: "binary frames are not supported",
                        };
                    }
                    let _ = inbound_tx
                        .try_send(Err(TransportError::new("binary frames are not supported")));
                    stop_reader.cancel();
                    break;
                }
                Some(Ok(Message::Close(_))) | None => {
                    break;
                }
                Some(Err(err)) => {
                    let _ = inbound_tx.try_send(Err(TransportError::new(err.to_string())));
                    stop_reader.cancel();
                    break;
                }
            }
        }
        drop(inbound_tx);
    };

    let stop_writer = stop.clone();
    let close_reason_writer = Arc::clone(&close_reason);
    let shutdown_writer = shutdown.clone();
    let writer_fut = async move {
        let mut ping = tokio::time::interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            let msg = tokio::select! {
                biased;
                _ = stop_writer.cancelled() => break,
                _ = shutdown_writer.cancelled() => break,
                item = outbound_rx.recv() => match item {
                    Some(text) => Message::Text(Utf8Bytes::from(text)),
                    None => break,
                },
                _ = ping.tick() => Message::Ping(Bytes::new()),
            };

            let send_res = tokio::select! {
                biased;
                _ = stop_writer.cancelled() => break,
                _ = shutdown_writer.cancelled() => break,
                res = tokio::time::timeout(WRITE_TIMEOUT, ws_sink.send(msg)) => res,
            };

            match send_res {
                Ok(Ok(())) => {}
                Ok(Err(_)) | Err(_) => {
                    stop_writer.cancel();
                    break;
                }
            }
        }

        // Determine close frame.
        let frame = if shutdown_writer.is_cancelled() {
            CloseFrame {
                code: 1001,
                reason: Utf8Bytes::from_static("server shutting down"),
            }
        } else {
            let reason = close_reason_writer
                .lock()
                .expect("close_reason lock poisoned")
                .clone();
            CloseFrame {
                code: reason.code,
                reason: Utf8Bytes::from_static(reason.reason),
            }
        };

        let _ = tokio::time::timeout(
            CLOSE_SEND_TIMEOUT,
            ws_sink.send(Message::Close(Some(frame))),
        )
        .await;
        let _ = tokio::time::timeout(CLOSE_SEND_TIMEOUT, ws_sink.close()).await;
        stop_writer.cancel();
        let _ = writer_done_tx.send(());
    };

    tokio::join!(reader_fut, writer_fut);
}

type SendFut = Pin<Box<dyn std::future::Future<Output = Result<(), ()>> + Send>>;

pub(crate) struct WsSink {
    tx: Option<mpsc::Sender<String>>,
    pending_send: Option<SendFut>,
    writer_done: Option<oneshot::Receiver<()>>,
}

impl Sink<String> for WsSink {
    type Error = TransportError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if let Some(fut) = self.pending_send.as_mut() {
            match fut.poll_unpin(cx) {
                Poll::Ready(Ok(())) => {
                    self.pending_send = None;
                    Poll::Ready(Ok(()))
                }
                Poll::Ready(Err(())) => {
                    self.pending_send = None;
                    Poll::Ready(Err(TransportError::new("websocket closed")))
                }
                Poll::Pending => Poll::Pending,
            }
        } else if self.tx.is_some() {
            Poll::Ready(Ok(()))
        } else {
            Poll::Ready(Err(TransportError::new("websocket sink already closed")))
        }
    }

    fn start_send(mut self: Pin<&mut Self>, item: String) -> Result<(), Self::Error> {
        let Some(tx) = self.tx.clone() else {
            return Err(TransportError::new("websocket sink already closed"));
        };
        self.pending_send = Some(Box::pin(async move { tx.send(item).await.map_err(|_| ()) }));
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_ready(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.as_mut().poll_flush(cx)?.is_pending() {
            return Poll::Pending;
        }
        // Drop the sender so the writer task drains remaining frames and sends the Close frame.
        self.tx = None;
        if let Some(rx) = self.writer_done.as_mut() {
            match rx.poll_unpin(cx) {
                Poll::Ready(_) => {
                    self.writer_done = None;
                    Poll::Ready(Ok(()))
                }
                Poll::Pending => Poll::Pending,
            }
        } else {
            Poll::Ready(Ok(()))
        }
    }
}

pub(crate) struct WsStream {
    rx: mpsc::Receiver<Result<String, TransportError>>,
}

impl Stream for WsStream {
    type Item = Result<String, TransportError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}
