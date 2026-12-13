use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use futures_util::{Sink, Stream};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use weftline::rpc::{
    CallError, Closed, EndReason, Handler, Limits, Peer, RpcError, Transport, TransportError,
    TryNotifyError, connection, serve,
};

// ---------------------------------------------------------------------------
// Bounded in-memory Transport for tests
// ---------------------------------------------------------------------------

type PermitFuture = Pin<
    Box<
        dyn Future<
                Output = Result<
                    mpsc::OwnedPermit<Result<String, TransportError>>,
                    mpsc::error::SendError<()>,
                >,
            > + Send,
    >,
>;

struct ChannelSink {
    tx: mpsc::Sender<Result<String, TransportError>>,
    reserve: Option<PermitFuture>,
    permit: Option<mpsc::OwnedPermit<Result<String, TransportError>>>,
}

impl ChannelSink {
    fn new(tx: mpsc::Sender<Result<String, TransportError>>) -> Self {
        Self {
            tx,
            reserve: None,
            permit: None,
        }
    }
}

impl Sink<String> for ChannelSink {
    type Error = TransportError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.permit.is_some() {
            return Poll::Ready(Ok(()));
        }
        if self.reserve.is_none() {
            let tx = self.tx.clone();
            self.reserve = Some(Box::pin(async move { tx.reserve_owned().await }));
        }
        let fut = self.reserve.as_mut().expect("reserve set");
        match fut.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(permit)) => {
                self.reserve = None;
                self.permit = Some(permit);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(_)) => {
                self.reserve = None;
                Poll::Ready(Err(TransportError::new("peer closed")))
            }
        }
    }

    fn start_send(mut self: Pin<&mut Self>, item: String) -> Result<(), Self::Error> {
        let permit = self
            .permit
            .take()
            .ok_or_else(|| TransportError::new("start_send without poll_ready"))?;
        permit.send(Ok(item));
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        self.permit = None;
        self.reserve = None;
        Poll::Ready(Ok(()))
    }
}

struct ChannelStream {
    rx: mpsc::Receiver<Result<String, TransportError>>,
}

impl Stream for ChannelStream {
    type Item = Result<String, TransportError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

struct MemTransport {
    tx: mpsc::Sender<Result<String, TransportError>>,
    rx: mpsc::Receiver<Result<String, TransportError>>,
}

impl MemTransport {
    fn pair(cap: usize) -> (Self, Self) {
        let (tx_a, rx_b) = mpsc::channel(cap);
        let (tx_b, rx_a) = mpsc::channel(cap);
        (Self { tx: tx_a, rx: rx_a }, Self { tx: tx_b, rx: rx_b })
    }

    fn raw_pair(cap: usize) -> (Self, RawPeer) {
        let (tx_to_raw, rx_from_rpc) = mpsc::channel(cap);
        let (tx_to_rpc, rx_from_raw) = mpsc::channel(cap);
        (
            Self {
                tx: tx_to_raw,
                rx: rx_from_raw,
            },
            RawPeer {
                tx: tx_to_rpc,
                rx: rx_from_rpc,
            },
        )
    }
}

impl Transport for MemTransport {
    type Sink = ChannelSink;
    type Stream = ChannelStream;

    fn split(self) -> (Self::Sink, Self::Stream) {
        (ChannelSink::new(self.tx), ChannelStream { rx: self.rx })
    }
}

struct RawPeer {
    tx: mpsc::Sender<Result<String, TransportError>>,
    rx: mpsc::Receiver<Result<String, TransportError>>,
}

impl RawPeer {
    async fn send_raw(&self, text: impl Into<String>) {
        self.tx
            .send(Ok(text.into()))
            .await
            .expect("send_raw to rpc");
    }

    async fn send_err(&self, err: TransportError) {
        self.tx.send(Err(err)).await.expect("send_err to rpc");
    }

    async fn recv_raw(&mut self) -> Option<String> {
        self.rx.recv().await.map(|r| r.expect("raw recv ok"))
    }

    async fn recv_json(&mut self) -> Value {
        let raw = self.recv_raw().await.expect("expected json frame");
        serde_json::from_str(&raw).expect("valid json from rpc")
    }
}

// ---------------------------------------------------------------------------
// Reusable handlers
// ---------------------------------------------------------------------------

struct EchoHandler;

#[async_trait]
impl Handler for EchoHandler {
    async fn request(&self, _peer: &Peer, method: &str, params: Value) -> Result<Value, RpcError> {
        match method {
            "ping" => Ok(json!("pong")),
            "echo" => Ok(params),
            "fail" => Err(RpcError::protocol("custom_fail", "failed on purpose")),
            _ => Err(RpcError::method_not_found(format!(
                "unknown method {method}"
            ))),
        }
    }

    async fn notification(&self, _peer: &Peer, _method: &str, _params: Value) {}
}

// ---------------------------------------------------------------------------
// 1. Both sides requesting at the same time
// ---------------------------------------------------------------------------

#[tokio::test]
async fn both_sides_requesting_concurrently() {
    let (ta, tb) = MemTransport::pair(32);
    let cancel_a = CancellationToken::new();
    let cancel_b = CancellationToken::new();

    let (peer_a, conn_a) = connection(
        ta,
        Arc::new(EchoHandler),
        Limits::default(),
        cancel_a.clone(),
    );
    let (peer_b, conn_b) = connection(
        tb,
        Arc::new(EchoHandler),
        Limits::default(),
        cancel_b.clone(),
    );

    let task_a = tokio::spawn(conn_a.run());
    let task_b = tokio::spawn(conn_b.run());

    let mut futs = Vec::new();
    for i in 0..20 {
        let pa = peer_a.clone();
        let pb = peer_b.clone();
        futs.push(tokio::spawn(async move {
            let res = pa
                .request("echo", json!({"from": "a", "i": i}), Duration::from_secs(5))
                .await
                .expect("a->b request");
            assert_eq!(res, json!({"from": "a", "i": i}));
        }));
        futs.push(tokio::spawn(async move {
            let res = pb
                .request("echo", json!({"from": "b", "i": i}), Duration::from_secs(5))
                .await
                .expect("b->a request");
            assert_eq!(res, json!({"from": "b", "i": i}));
        }));
    }

    for r in join_all(futs).await {
        r.expect("task ok");
    }

    assert_eq!(peer_a.pending_count(), 0);
    assert_eq!(peer_b.pending_count(), 0);

    peer_a.close();
    assert_eq!(task_a.await.unwrap(), EndReason::Closed);
    assert_eq!(task_b.await.unwrap(), EndReason::Eof);
}

// ---------------------------------------------------------------------------
// 2. Incoming requests strictly ordered and serial (one at a time)
// ---------------------------------------------------------------------------

struct SerialHandler {
    active: AtomicUsize,
    max_active: AtomicUsize,
    order: Mutex<Vec<u64>>,
    first_started: Notify,
    first_release: Notify,
}

#[async_trait]
impl Handler for SerialHandler {
    async fn request(&self, _peer: &Peer, _method: &str, params: Value) -> Result<Value, RpcError> {
        let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(now, Ordering::SeqCst);

        let seq = params.as_u64().unwrap();
        if seq == 0 {
            self.first_started.notify_one();
            self.first_release.notified().await;
        }
        self.order.lock().unwrap().push(seq);

        self.active.fetch_sub(1, Ordering::SeqCst);
        Ok(json!(seq))
    }

    async fn notification(&self, _peer: &Peer, _method: &str, _params: Value) {}
}

#[tokio::test]
async fn incoming_requests_strictly_ordered_and_serial() {
    let (transport, mut raw) = MemTransport::raw_pair(64);
    let handler = Arc::new(SerialHandler {
        active: AtomicUsize::new(0),
        max_active: AtomicUsize::new(0),
        order: Mutex::new(Vec::new()),
        first_started: Notify::new(),
        first_release: Notify::new(),
    });
    let cancel = CancellationToken::new();
    let (_peer, conn) = connection(
        transport,
        Arc::clone(&handler),
        Limits::default(),
        cancel.clone(),
    );
    let runner = tokio::spawn(conn.run());

    // Send request 0 and wait until the handler is actively inside it.
    raw.send_raw(r#"{"jsonrpc":"2.0","id":0,"method":"step","params":0}"#)
        .await;
    handler.first_started.notified().await;

    // Enqueue requests 1..20 while request 0 is blocked.
    for i in 1..20u64 {
        raw.send_raw(format!(
            r#"{{"jsonrpc":"2.0","id":{i},"method":"step","params":{i}}}"#
        ))
        .await;
    }

    // Release request 0 and collect all 20 responses.
    handler.first_release.notify_one();

    for i in 0..20u64 {
        let resp = raw.recv_json().await;
        assert_eq!(resp["id"], json!(i));
        assert_eq!(resp["result"], json!(i));
    }

    assert_eq!(handler.max_active.load(Ordering::SeqCst), 1);
    let recorded: Vec<u64> = handler.order.lock().unwrap().clone();
    let expected: Vec<u64> = (0..20).collect();
    assert_eq!(recorded, expected);

    drop(raw);
    assert_eq!(runner.await.unwrap(), EndReason::Eof);
}

// ---------------------------------------------------------------------------
// 3. Response processed immediately during a busy handler
// ---------------------------------------------------------------------------

struct BlockingHandler {
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl Handler for BlockingHandler {
    async fn request(
        &self,
        _peer: &Peer,
        _method: &str,
        _params: Value,
    ) -> Result<Value, RpcError> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(json!("done"))
    }

    async fn notification(&self, _peer: &Peer, _method: &str, _params: Value) {}
}

#[tokio::test]
async fn response_processed_during_busy_handler() {
    let (ta, tb) = MemTransport::pair(16);
    let cancel = CancellationToken::new();

    let blocking = Arc::new(BlockingHandler {
        entered: Notify::new(),
        release: Notify::new(),
    });

    let (peer_a, conn_a) = connection(ta, Arc::new(EchoHandler), Limits::default(), cancel.clone());
    let (peer_b, conn_b) = connection(tb, Arc::clone(&blocking), Limits::default(), cancel.clone());

    let task_a = tokio::spawn(conn_a.run());
    let task_b = tokio::spawn(conn_b.run());

    // Start a slow request from A to B so B's handler is blocked.
    let pa = peer_a.clone();
    let slow_req = tokio::spawn(async move {
        pa.request("slow", Value::Null, Duration::from_secs(5))
            .await
    });
    blocking.entered.notified().await;

    // While B's handler is busy, B sends a request to A and receives A's response at once.
    let pong = peer_b
        .request("ping", Value::Null, Duration::from_secs(5))
        .await
        .expect("response must arrive while handler is busy");
    assert_eq!(pong, json!("pong"));

    // Now unblock B's handler and verify the slow request finishes.
    blocking.release.notify_one();
    assert_eq!(slow_req.await.unwrap().unwrap(), json!("done"));

    cancel.cancel();
    assert_eq!(task_a.await.unwrap(), EndReason::Cancelled);
    assert_eq!(task_b.await.unwrap(), EndReason::Cancelled);
}

// ---------------------------------------------------------------------------
// 4. Handler calling back into peer + full incoming queue (no deadlock)
// ---------------------------------------------------------------------------

struct CallbackHandler {
    callback_started: Notify,
}

#[async_trait]
impl Handler for CallbackHandler {
    async fn request(&self, peer: &Peer, method: &str, params: Value) -> Result<Value, RpcError> {
        match method {
            "outer" => {
                self.callback_started.notify_one();
                let res = peer
                    .request("inner", params, Duration::from_secs(5))
                    .await
                    .map_err(|e| RpcError::protocol("internal", e.to_string()))?;
                Ok(json!({ "wrapped": res }))
            }
            "ping" => Ok(json!("pong")),
            _ => Err(RpcError::method_not_found("unknown")),
        }
    }

    async fn notification(&self, _peer: &Peer, _method: &str, _params: Value) {}
}

#[tokio::test]
async fn handler_callback_and_full_incoming_queue_no_deadlock() {
    let (transport, mut raw) = MemTransport::raw_pair(64);
    let handler = Arc::new(CallbackHandler {
        callback_started: Notify::new(),
    });
    let limits = Limits {
        max_incoming_queue: 2,
        max_outbound_queue: 32,
        max_pending_requests: 8,
        max_bad_messages: 5,
    };
    let cancel = CancellationToken::new();
    let (peer, conn) = connection(transport, Arc::clone(&handler), limits, cancel.clone());
    let runner = tokio::spawn(conn.run());

    // 1. Trigger "outer", which calls back into peer with "inner".
    raw.send_raw(r#"{"jsonrpc":"2.0","id":"outer-1","method":"outer","params":{"x":7}}"#)
        .await;
    handler.callback_started.notified().await;

    // Receive the callback request ("inner") from the handler.
    let cb_req = raw.recv_json().await;
    assert_eq!(cb_req["method"], json!("inner"));
    let cb_id = cb_req["id"].as_str().unwrap().to_owned();
    assert!(cb_id.starts_with("rpc-"));

    // 2. BEFORE answering "inner", flood 5 incoming requests (queue capacity is 2).
    //    Requests 1 and 2 fit in incoming_queue; requests 3, 4, 5 must be rejected
    //    with `overloaded` without blocking the reader.
    for i in 1..=5 {
        raw.send_raw(format!(
            r#"{{"jsonrpc":"2.0","id":"flood-{i}","method":"ping"}}"#
        ))
        .await;
    }

    // 3. Now send the response to "inner". Because the reader never blocked on
    //    the full incoming queue, this response is processed immediately!
    raw.send_raw(format!(
        r#"{{"jsonrpc":"2.0","id":"{cb_id}","result":{{"y":14}}}}"#
    ))
    .await;

    // Collect all 6 responses: outer-1, flood-1..=5.
    let mut overloaded = 0usize;
    let mut ok_flood = 0usize;
    let mut got_outer = false;
    for _ in 0..6 {
        let msg = raw.recv_json().await;
        let id = msg["id"].as_str().unwrap();
        if id == "outer-1" {
            assert_eq!(msg["result"], json!({ "wrapped": { "y": 14 } }));
            got_outer = true;
        } else if msg.get("error").is_some() {
            assert_eq!(msg["error"]["code"], json!(-32000));
            assert_eq!(msg["error"]["data"]["code"], json!("overloaded"));
            overloaded += 1;
        } else {
            assert_eq!(msg["result"], json!("pong"));
            ok_flood += 1;
        }
    }

    assert!(got_outer);
    assert_eq!(ok_flood, 2);
    assert_eq!(overloaded, 3);
    assert_eq!(peer.pending_count(), 0);

    drop(raw);
    assert_eq!(runner.await.unwrap(), EndReason::Eof);
}

// ---------------------------------------------------------------------------
// 5. Timeout, dropped future, disconnect clean-up, max pending (tokio::time::pause)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn timeout_dropped_future_and_disconnect_cleanup() {
    tokio::time::pause();

    let (transport, mut raw) = MemTransport::raw_pair(32);
    let limits = Limits {
        max_pending_requests: 2,
        ..Limits::default()
    };
    let cancel = CancellationToken::new();
    let (peer, conn) = connection(transport, Arc::new(EchoHandler), limits, cancel.clone());
    let runner = tokio::spawn(conn.run());

    // (a) Timeout removes pending entry and late response is ignored.
    let req_fut = peer.request("hang", Value::Null, Duration::from_secs(5));
    tokio::pin!(req_fut);

    let err = req_fut.await.unwrap_err();
    assert_eq!(err, CallError::Timeout);
    assert_eq!(peer.pending_count(), 0);

    // Read the timed-out request from raw and send a late response; it must be ignored.
    let timed_out_req = raw.recv_json().await;
    let timed_out_id = timed_out_req["id"].as_str().unwrap().to_owned();
    raw.send_raw(format!(
        r#"{{"jsonrpc":"2.0","id":"{timed_out_id}","result":"too late"}}"#
    ))
    .await;

    // Also send a completely unknown response id; must be ignored.
    raw.send_raw(r#"{"jsonrpc":"2.0","id":"unknown-999","result":"ghost"}"#)
        .await;

    // (b) Dropping the request future removes the pending entry immediately.
    {
        let mut dropped_fut = Box::pin(peer.request("hang2", Value::Null, Duration::from_secs(60)));
        // Drive until raw peer receives the outbound request frame.
        let recv_frame = tokio::select! {
            _ = &mut dropped_fut => panic!("request should still be pending"),
            frame = raw.recv_json() => frame,
        };
        assert_eq!(recv_frame["method"], json!("hang2"));
        assert_eq!(peer.pending_count(), 1);
        drop(dropped_fut);
    }
    assert_eq!(peer.pending_count(), 0);

    // (c) Max pending limit & disconnect fails every waiting request at once.
    let p1 = peer.clone();
    let p2 = peer.clone();
    let h1 =
        tokio::spawn(async move { p1.request("w1", Value::Null, Duration::from_secs(60)).await });
    let h2 =
        tokio::spawn(async move { p2.request("w2", Value::Null, Duration::from_secs(60)).await });

    // Wait until both requests are sent over the wire.
    let _ = raw.recv_json().await;
    let _ = raw.recv_json().await;
    assert_eq!(peer.pending_count(), 2);

    // 3rd concurrent request exceeds max_pending_requests (2).
    let third = peer
        .request("w3", Value::Null, Duration::from_secs(60))
        .await;
    assert_eq!(third, Err(CallError::TooManyPending));
    assert_eq!(peer.pending_count(), 2);

    // Disconnect raw peer: both waiting requests must fail immediately with Closed.
    drop(raw);
    assert_eq!(h1.await.unwrap(), Err(CallError::Closed));
    assert_eq!(h2.await.unwrap(), Err(CallError::Closed));
    assert_eq!(peer.pending_count(), 0);

    peer.closed().await;
    assert_eq!(runner.await.unwrap(), EndReason::Eof);
}

// ---------------------------------------------------------------------------
// 6. Slow reader with bounded memory
// ---------------------------------------------------------------------------

#[tokio::test]
async fn slow_reader_bounded_memory() {
    let (transport, mut raw) = MemTransport::raw_pair(2);
    let limits = Limits {
        max_outbound_queue: 4,
        ..Limits::default()
    };
    let cancel = CancellationToken::new();
    let (peer, conn) = connection(transport, Arc::new(EchoHandler), limits, cancel.clone());
    let runner = tokio::spawn(conn.run());

    // Never read from `raw` while pumping notifications.
    let mut accepted = 0usize;
    let mut full_count = 0usize;
    for i in 0..100 {
        // Yield once on early iterations so the writer task fills the transport channel too.
        if i < 10 {
            tokio::task::yield_now().await;
        }
        match peer.try_notify("evt", json!({"i": i})) {
            Ok(()) => accepted += 1,
            Err(TryNotifyError::Full) => full_count += 1,
            Err(TryNotifyError::Closed) => panic!("unexpected close"),
        }
    }

    // Bounded: at most max_outbound_queue (4) + transport cap (2) + 1 in-flight in writer.
    assert!(
        accepted <= 7,
        "expected bounded accepted notifications, got {accepted}"
    );
    assert!(full_count >= 93, "expected Full backpressure");

    // `notify().await` waits for queue space and succeeds once the reader drains.
    let p_notify = peer.clone();
    let (sent_tx, mut sent_rx) = oneshot::channel();
    let notify_task = tokio::spawn(async move {
        let res = p_notify.notify("evt", json!({"final": true})).await;
        let _ = sent_tx.send(res);
    });

    // Drain messages from raw until `notify_task` completes.
    let mut drained = 0usize;
    while sent_rx.try_recv().is_err() {
        let msg = raw.recv_json().await;
        assert_eq!(msg["method"], json!("evt"));
        drained += 1;
        if drained > accepted + 2 {
            panic!("drained more messages than sent");
        }
    }
    notify_task.await.unwrap();

    // Closing the peer fails subsequent notify/try_notify with Closed.
    peer.close();
    assert_eq!(peer.notify("evt", Value::Null).await, Err(Closed));
    assert_eq!(
        peer.try_notify("evt", Value::Null),
        Err(TryNotifyError::Closed)
    );
    assert_eq!(runner.await.unwrap(), EndReason::Closed);
}

// ---------------------------------------------------------------------------
// 7. Every malformed input, ID echoing, missing params, notifications, max_bad_messages
// ---------------------------------------------------------------------------

#[tokio::test]
async fn malformed_inputs_and_bad_message_limit() {
    let (transport, mut raw) = MemTransport::raw_pair(64);
    let limits = Limits {
        max_bad_messages: 3,
        ..Limits::default()
    };
    let cancel = CancellationToken::new();
    let (_peer, conn) = connection(transport, Arc::new(EchoHandler), limits, cancel.clone());
    let runner = tokio::spawn(conn.run());

    let cases: Vec<(&str, i64, Value)> = vec![
        // Parse errors (-32700)
        ("{not json", RpcError::PARSE_ERROR, Value::Null),
        ("", RpcError::PARSE_ERROR, Value::Null),
        // Batches (-32600)
        ("[]", RpcError::INVALID_REQUEST, Value::Null),
        (
            r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        // Non-object top-level (-32600)
        ("42", RpcError::INVALID_REQUEST, Value::Null),
        (r#""hello""#, RpcError::INVALID_REQUEST, Value::Null),
        ("true", RpcError::INVALID_REQUEST, Value::Null),
        ("null", RpcError::INVALID_REQUEST, Value::Null),
        // Wrong or missing jsonrpc (-32600)
        (
            r#"{"jsonrpc":"1.0","id":1,"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            json!(1),
        ),
        (
            r#"{"jsonrpc":2,"id":"x","method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            json!("x"),
        ),
        (
            r#"{"id":2,"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            json!(2),
        ),
        // Invalid IDs (-32600, id: null)
        (
            r#"{"jsonrpc":"2.0","id":1.5,"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        (
            r#"{"jsonrpc":"2.0","id":1.0,"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        (
            r#"{"jsonrpc":"2.0","id":true,"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        (
            r#"{"jsonrpc":"2.0","id":false,"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        (
            r#"{"jsonrpc":"2.0","id":[1],"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        (
            r#"{"jsonrpc":"2.0","id":{"a":1},"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        (
            r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        // Both result and error (-32600)
        (
            r#"{"jsonrpc":"2.0","id":9,"result":1,"error":{"code":-1,"message":"x"}}"#,
            RpcError::INVALID_REQUEST,
            json!(9),
        ),
        // Neither method nor result/error (-32600)
        (
            r#"{"jsonrpc":"2.0","id":10}"#,
            RpcError::INVALID_REQUEST,
            json!(10),
        ),
        // Both method and result (-32600)
        (
            r#"{"jsonrpc":"2.0","id":11,"method":"ping","result":1}"#,
            RpcError::INVALID_REQUEST,
            json!(11),
        ),
        // Non-string method (-32600)
        (
            r#"{"jsonrpc":"2.0","id":12,"method":123}"#,
            RpcError::INVALID_REQUEST,
            json!(12),
        ),
        // Response without id (-32600)
        (
            r#"{"jsonrpc":"2.0","result":1}"#,
            RpcError::INVALID_REQUEST,
            Value::Null,
        ),
        // Response with malformed error object (-32600)
        (
            r#"{"jsonrpc":"2.0","id":13,"error":"boom"}"#,
            RpcError::INVALID_REQUEST,
            json!(13),
        ),
        (
            r#"{"jsonrpc":"2.0","id":14,"error":{"code":1.5,"message":"bad"}}"#,
            RpcError::INVALID_REQUEST,
            json!(14),
        ),
        (
            r#"{"jsonrpc":"2.0","id":15,"error":{"code":-1}}"#,
            RpcError::INVALID_REQUEST,
            json!(15),
        ),
    ];

    for (raw_msg, expected_code, expected_id) in cases {
        raw.send_raw(raw_msg).await;
        let resp = raw.recv_json().await;
        assert_eq!(resp["jsonrpc"], json!("2.0"), "input: {raw_msg}");
        assert_eq!(resp["id"], expected_id, "input: {raw_msg}");
        assert_eq!(
            resp["error"]["code"],
            json!(expected_code),
            "input: {raw_msg}"
        );

        // Send a valid notification to reset `bad_streak` (and verify notifications get no reply).
        raw.send_raw(r#"{"jsonrpc":"2.0","method":"noop"}"#).await;
    }

    // Valid IDs echoed unchanged (string, negative int, zero, positive int, u64::MAX),
    // and missing `params` becomes `Value::Null`.
    let id_cases: Vec<(&str, Value)> = vec![
        (r#""str-id""#, json!("str-id")),
        ("-42", json!(-42)),
        ("0", json!(0)),
        ("123456", json!(123456)),
        ("18446744073709551615", json!(u64::MAX)),
    ];
    for (id_literal, expected_id) in id_cases {
        raw.send_raw(format!(
            r#"{{"jsonrpc":"2.0","id":{id_literal},"method":"echo"}}"#
        ))
        .await;
        let resp = raw.recv_json().await;
        assert_eq!(resp["id"], expected_id);
        assert_eq!(resp["result"], Value::Null);
    }

    // Now send 3 consecutive bad messages (max_bad_messages = 3) -> connection ends.
    for _ in 0..3 {
        raw.send_raw("{bad").await;
    }
    for _ in 0..3 {
        let resp = raw.recv_json().await;
        assert_eq!(resp["error"]["code"], json!(RpcError::PARSE_ERROR));
    }

    assert_eq!(runner.await.unwrap(), EndReason::TooManyBadMessages);
}

// ---------------------------------------------------------------------------
// 8. ID collision between both sides
// ---------------------------------------------------------------------------

#[tokio::test]
async fn id_collision_between_both_sides() {
    let (transport, mut raw) = MemTransport::raw_pair(16);
    let cancel = CancellationToken::new();
    let (peer, conn) = connection(
        transport,
        Arc::new(EchoHandler),
        Limits::default(),
        cancel.clone(),
    );
    let runner = tokio::spawn(conn.run());

    // Start an outbound request from our peer; its first id is "rpc-1".
    let p = peer.clone();
    let req_task = tokio::spawn(async move {
        p.request("remote_op", json!("from-core"), Duration::from_secs(5))
            .await
    });

    let outbound = raw.recv_json().await;
    let our_id = outbound["id"].as_str().unwrap().to_owned();
    assert_eq!(our_id, "rpc-1");

    // While our "rpc-1" is pending, the remote peer sends an incoming REQUEST
    // with the EXACT SAME id "rpc-1"!
    raw.send_raw(r#"{"jsonrpc":"2.0","id":"rpc-1","method":"echo","params":"from-peer"}"#)
        .await;

    // Our handler replies to the peer's "rpc-1" request without disturbing our pending "rpc-1".
    let peer_resp = raw.recv_json().await;
    assert_eq!(peer_resp["id"], json!("rpc-1"));
    assert_eq!(peer_resp["result"], json!("from-peer"));
    assert_eq!(peer.pending_count(), 1);

    // Now the remote peer sends the RESPONSE to our "rpc-1" request.
    raw.send_raw(r#"{"jsonrpc":"2.0","id":"rpc-1","result":"remote-answer"}"#)
        .await;

    let our_result = req_task.await.unwrap().expect("our request succeeds");
    assert_eq!(our_result, json!("remote-answer"));
    assert_eq!(peer.pending_count(), 0);

    drop(raw);
    assert_eq!(runner.await.unwrap(), EndReason::Eof);
}

// ---------------------------------------------------------------------------
// 9. Panicking handler answers `internal` and keeps going
// ---------------------------------------------------------------------------

struct PanicHandler;

#[async_trait]
impl Handler for PanicHandler {
    async fn request(&self, _peer: &Peer, method: &str, params: Value) -> Result<Value, RpcError> {
        if method == "boom" {
            panic!("handler exploded");
        }
        Ok(params)
    }

    async fn notification(&self, _peer: &Peer, method: &str, _params: Value) {
        if method == "boom_notify" {
            panic!("notification handler exploded");
        }
    }
}

#[tokio::test]
async fn panicking_handler_returns_internal_and_continues() {
    let (transport, mut raw) = MemTransport::raw_pair(16);
    let cancel = CancellationToken::new();
    let (_peer, conn) = connection(transport, Arc::new(PanicHandler), Limits::default(), cancel);
    let runner = tokio::spawn(conn.run());

    // Request panic -> protocol error "internal" (-32000, data.code = "internal").
    raw.send_raw(r#"{"jsonrpc":"2.0","id":1,"method":"boom"}"#)
        .await;
    let resp = raw.recv_json().await;
    assert_eq!(resp["id"], json!(1));
    assert_eq!(resp["error"]["code"], json!(-32000));
    assert_eq!(resp["error"]["data"]["code"], json!("internal"));

    // Notification panic -> no response, connection stays alive.
    raw.send_raw(r#"{"jsonrpc":"2.0","method":"boom_notify"}"#)
        .await;

    // Subsequent valid request works normally.
    raw.send_raw(r#"{"jsonrpc":"2.0","id":2,"method":"echo","params":{"ok":true}}"#)
        .await;
    let resp2 = raw.recv_json().await;
    assert_eq!(resp2["id"], json!(2));
    assert_eq!(resp2["result"], json!({"ok": true}));

    drop(raw);
    assert_eq!(runner.await.unwrap(), EndReason::Eof);
}

// ---------------------------------------------------------------------------
// 10. Cancel, peer.close, transport error, and `serve` entrypoint
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cancel_and_transport_error_and_serve() {
    // External cancel via `serve`.
    let (transport, _raw) = MemTransport::raw_pair(8);
    let cancel = CancellationToken::new();
    let cancel_clone = cancel.clone();
    let task = tokio::spawn(serve(
        transport,
        Arc::new(EchoHandler),
        Limits::default(),
        cancel_clone,
    ));
    cancel.cancel();
    assert_eq!(task.await.unwrap(), EndReason::Cancelled);

    // Transport read error.
    let (transport, raw) = MemTransport::raw_pair(8);
    let cancel = CancellationToken::new();
    let (peer, conn) = connection(transport, Arc::new(EchoHandler), Limits::default(), cancel);
    let task = tokio::spawn(conn.run());
    raw.send_err(TransportError::new("socket reset")).await;
    assert_eq!(
        task.await.unwrap(),
        EndReason::TransportError(TransportError::new("socket reset"))
    );
    peer.closed().await;
}

struct RefusingHandler;

#[async_trait]
impl Handler for RefusingHandler {
    async fn request(
        &self,
        _peer: &Peer,
        _method: &str,
        _params: Value,
    ) -> Result<Value, RpcError> {
        Err(RpcError::protocol("unsupported_version", "no common version").and_close())
    }

    async fn notification(&self, _peer: &Peer, _method: &str, _params: Value) {}
}

#[tokio::test]
async fn refusing_error_is_delivered_before_the_connection_closes() {
    let (transport, mut raw) = MemTransport::raw_pair(1);
    let run = tokio::spawn(serve(
        transport,
        Arc::new(RefusingHandler),
        Limits::default(),
        CancellationToken::new(),
    ));
    for id in 1..=2 {
        // The second one may arrive after the end; it must never be answered.
        let _ = raw
            .tx
            .send(Ok(format!(
                r#"{{"jsonrpc":"2.0","id":{id},"method":"initialize"}}"#
            )))
            .await;
    }
    let answer = raw.recv_json().await;
    assert_eq!(answer["id"], json!(1));
    assert_eq!(answer["error"]["data"]["code"], "unsupported_version");
    assert_eq!(raw.recv_raw().await, None);
    assert_eq!(run.await.unwrap(), EndReason::Refused);
}

// ---------------------------------------------------------------------------
// 11. Fuzz loop: thousands of random byte & JSON strings never panic or end early
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn range(&mut self, bound: usize) -> usize {
        (self.next() as usize) % bound
    }
}

fn gen_random_input(rng: &mut Rng, i: usize) -> String {
    match i % 5 {
        0 => {
            // Arbitrary ASCII/UTF-8 garbage with JSON punctuation
            const CHARS: &[u8] = b"{}[]\":,0123456789.-eEtruefalsn\\/\n\t abcXYZ";
            let len = rng.range(64);
            let mut s = String::with_capacity(len);
            for _ in 0..len {
                s.push(CHARS[rng.range(CHARS.len())] as char);
            }
            s
        }
        1 => {
            // Valid JSON with random top-level type
            match rng.range(6) {
                0 => format!("{}", rng.next() as i64),
                1 => format!("{}.{}", rng.range(100), rng.range(100)),
                2 => "null".to_owned(),
                3 => "true".to_owned(),
                4 => format!("[{}, {}]", rng.range(10), rng.range(10)),
                _ => format!(r#""str-{}""#, rng.next()),
            }
        }
        2 => {
            // JSON object with adversarial jsonrpc/id/method/result/error fields
            let ver = ["\"2.0\"", "\"1.0\"", "2", "null", "true"][rng.range(5)];
            let id = ["1", "1.5", "null", "true", "[]", "{}", "\"s\"", "-9"][rng.range(8)];
            let kind = rng.range(4);
            match kind {
                0 => format!(r#"{{"jsonrpc":{ver},"id":{id},"method":"ping"}}"#),
                1 => format!(
                    r#"{{"jsonrpc":{ver},"id":{id},"result":123,"error":{{"code":-1,"message":"x"}}}}"#
                ),
                2 => {
                    format!(r#"{{"jsonrpc":{ver},"id":{id},"error":{{"code":1.5,"message":123}}}}"#)
                }
                _ => format!(r#"{{"jsonrpc":{ver},"id":{id},"method":123}}"#),
            }
        }
        3 => {
            // Random UTF-8 multibyte strings
            let samples = [
                "你好世界",
                "🚀🔥",
                "\u{0000}\u{001f}",
                "{\"jsonrpc\":\"2.0\",\"id\":\"🚀\",\"method\":\"ping\"}",
            ];
            samples[rng.range(samples.len())].to_owned()
        }
        _ => {
            // Unknown responses & notifications
            match rng.range(3) {
                0 => format!(
                    r#"{{"jsonrpc":"2.0","id":"ghost-{}","result":null}}"#,
                    rng.next()
                ),
                1 => r#"{"jsonrpc":"2.0","method":"notify_only","params":[1,2,3]}"#.to_owned(),
                _ => r#"{"jsonrpc":"2.0","id":null,"result":1}"#.to_owned(),
            }
        }
    }
}

#[tokio::test]
async fn fuzz_thousands_of_random_inputs_never_panics_or_ends_early() {
    let (transport, raw) = MemTransport::raw_pair(128);
    let limits = Limits {
        max_incoming_queue: 64,
        max_outbound_queue: 128,
        max_pending_requests: 32,
        max_bad_messages: usize::MAX,
    };
    let cancel = CancellationToken::new();
    let (_peer, conn) = connection(transport, Arc::new(EchoHandler), limits, cancel.clone());
    let runner = tokio::spawn(conn.run());

    let RawPeer { tx, mut rx } = raw;

    // Drain all responses concurrently so the outbound queue never stalls the fuzz loop.
    let drainer = tokio::spawn(async move {
        let mut count = 0usize;
        while let Some(Ok(frame)) = rx.recv().await {
            let parsed: Value = serde_json::from_str(&frame).expect("every reply is valid json");
            assert_eq!(parsed["jsonrpc"], json!("2.0"));
            count += 1;
            if parsed.get("id") == Some(&json!("final-sentinel")) {
                assert_eq!(parsed["result"], json!("pong"));
                return count;
            }
        }
        panic!("stream ended before final sentinel");
    });

    let mut rng = Rng(0xDEAD_BEEF_CAFE_BABE);
    for i in 0..3000 {
        let msg = gen_random_input(&mut rng, i);
        tx.send(Ok(msg)).await.expect("connection still open");
    }

    // Send a valid final sentinel request to prove the connection is still alive and healthy.
    tx.send(Ok(
        r#"{"jsonrpc":"2.0","id":"final-sentinel","method":"ping"}"#.to_owned(),
    ))
    .await
    .expect("sentinel sent");

    let replies = drainer.await.expect("drainer succeeded");
    assert!(
        replies > 1000,
        "expected many error/ok replies, got {replies}"
    );

    drop(tx);
    assert_eq!(runner.await.unwrap(), EndReason::Eof);
}
