#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);

/// Manages a real `weftline` binary process backed by a temp directory.
///
/// Kills the child on drop and prints captured stderr when a test panics.
pub struct CoreHarness {
    dir: TempDir,
    config_path: PathBuf,
    db_path: PathBuf,
    env: Vec<(String, String)>,
    child: Option<Child>,
    addr: Option<SocketAddr>,
    stderr_buf: Arc<Mutex<String>>,
    io_tasks: Vec<JoinHandle<()>>,
}

impl CoreHarness {
    /// Creates a harness with `config_yaml` written to `weftline.yaml` and
    /// optional extra files (e.g. prompt files) written relative to the temp
    /// directory. Does not start the process yet.
    pub fn new(config_yaml: &str, extra_files: &[(&str, &str)]) -> Self {
        let dir = TempDir::new().expect("create temp dir");
        for (rel_path, contents) in extra_files {
            let full = dir.path().join(rel_path);
            if let Some(parent) = full.parent() {
                std::fs::create_dir_all(parent).expect("create parent dir for extra file");
            }
            std::fs::write(&full, contents).expect("write extra file");
        }
        let config_path = dir.path().join("weftline.yaml");
        std::fs::write(&config_path, config_yaml).expect("write weftline.yaml");
        let db_path = dir.path().join("weftline.sqlite");

        Self {
            dir,
            config_path,
            db_path,
            env: Vec::new(),
            child: None,
            addr: None,
            stderr_buf: Arc::new(Mutex::new(String::new())),
            io_tasks: Vec::new(),
        }
    }

    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    pub fn config_path(&self) -> &Path {
        &self.config_path
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn set_env(&mut self, key: impl Into<String>, value: impl Into<String>) -> &mut Self {
        let key = key.into();
        let value = value.into();
        if let Some((_, existing)) = self.env.iter_mut().find(|(k, _)| k == &key) {
            *existing = value;
        } else {
            self.env.push((key, value));
        }
        self
    }

    pub fn clear_env(&mut self, key: &str) -> &mut Self {
        self.env.retain(|(k, _)| k != key);
        self
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr.expect("weftline is not started")
    }

    pub fn http_url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr(), path)
    }

    pub fn ws_url(&self) -> String {
        format!("ws://{}/plugin/v1", self.addr())
    }

    pub fn stderr(&self) -> String {
        self.stderr_buf
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Starts the `weftline` binary and waits until it prints
    /// `listening on http://ADDR`.
    pub async fn start(&mut self) -> SocketAddr {
        assert!(self.child.is_none(), "weftline is already running");
        self.stderr_buf
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.abort_io_tasks();

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_weftline"));
        cmd.arg("--config")
            .arg(&self.config_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if !self.env.iter().any(|(k, _)| k == "RUST_LOG") {
            cmd.env("RUST_LOG", "info");
        }
        for (k, v) in &self.env {
            cmd.env(k, v);
        }

        let mut child = cmd.spawn().expect("spawn weftline binary");
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");

        let stderr_buf = Arc::clone(&self.stderr_buf);
        let stderr_task = tokio::spawn(async move {
            let mut reader = stderr;
            let mut chunk = [0u8; 4096];
            loop {
                match reader.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let text = String::from_utf8_lossy(&chunk[..n]);
                        stderr_buf
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push_str(&text);
                    }
                }
            }
        });
        self.io_tasks.push(stderr_task);

        let mut stdout_reader = BufReader::new(stdout);
        let mut line = String::new();
        let ready = timeout(DEFAULT_TIMEOUT, async {
            loop {
                line.clear();
                let n = stdout_reader
                    .read_line(&mut line)
                    .await
                    .expect("read weftline stdout");
                if n == 0 {
                    return None;
                }
                let trimmed = line.trim();
                if let Some(addr_str) = trimmed.strip_prefix("listening on http://") {
                    let addr: SocketAddr = addr_str.parse().unwrap_or_else(|err| {
                        panic!("invalid listening address `{addr_str}`: {err}")
                    });
                    return Some(addr);
                }
            }
        })
        .await;

        let addr = match ready {
            Ok(Some(addr)) => addr,
            Ok(None) => {
                let status = child.wait().await.ok();
                // Allow stderr drain task to catch remaining output.
                tokio::task::yield_now().await;
                panic!(
                    "weftline exited before printing listening address (status={status:?})\n--- stderr ---\n{}",
                    self.stderr()
                );
            }
            Err(_) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                panic!(
                    "timed out waiting for weftline to print listening address\n--- stderr ---\n{}",
                    self.stderr()
                );
            }
        };

        // Keep draining stdout so the child never hits SIGPIPE.
        let stdout_drain = tokio::spawn(async move {
            let mut sink = Vec::new();
            let _ = stdout_reader.read_to_end(&mut sink).await;
        });
        self.io_tasks.push(stdout_drain);

        self.child = Some(child);
        self.addr = Some(addr);
        addr
    }

    /// Sends SIGKILL and waits for the child to exit.
    pub async fn sigkill(&mut self) -> ExitStatus {
        let mut child = self.child.take().expect("weftline is not running");
        self.addr = None;
        child.kill().await.expect("SIGKILL weftline");
        let status = timeout(DEFAULT_TIMEOUT, child.wait())
            .await
            .expect("timed out waiting for SIGKILLed child")
            .expect("wait on SIGKILLed child");
        self.drain_io_tasks().await;
        status
    }

    /// Sends SIGTERM without waiting for exit. Follow with [`Self::wait_exit`].
    pub fn send_sigterm(&self) {
        let child = self.child.as_ref().expect("weftline is not running");
        let pid = child.id().expect("child has pid");
        let kill_status = std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("invoke kill -TERM");
        assert!(kill_status.success(), "kill -TERM {pid} failed");
    }

    /// Sends SIGTERM and waits up to `wait_timeout` for the child to exit.
    pub async fn sigterm_and_wait(&mut self, wait_timeout: Duration) -> ExitStatus {
        self.send_sigterm();
        self.wait_exit(wait_timeout).await
    }

    /// Waits for the child to exit by itself (for example on a crash point).
    pub async fn wait_exit(&mut self, wait_timeout: Duration) -> ExitStatus {
        let mut child = self.child.take().expect("weftline is not running");
        self.addr = None;
        let status = match timeout(wait_timeout, child.wait()).await {
            Ok(Ok(status)) => status,
            Ok(Err(err)) => panic!("wait on child failed: {err}"),
            Err(_) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                panic!(
                    "weftline did not exit by itself within {wait_timeout:?}\n--- stderr ---\n{}",
                    self.stderr()
                );
            }
        };
        self.drain_io_tasks().await;
        status
    }

    /// Starts the binary again against the same config and database.
    pub async fn restart(&mut self) -> SocketAddr {
        assert!(
            self.child.is_none(),
            "stop or kill weftline before calling restart()"
        );
        self.start().await
    }

    fn abort_io_tasks(&mut self) {
        for task in self.io_tasks.drain(..) {
            task.abort();
        }
    }

    async fn drain_io_tasks(&mut self) {
        for task in self.io_tasks.drain(..) {
            let _ = timeout(Duration::from_secs(2), task).await;
        }
    }
}

impl Drop for CoreHarness {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
        }
        self.abort_io_tasks();
        if std::thread::panicking() {
            let stderr = self.stderr();
            if !stderr.is_empty() {
                eprintln!("=== weftline stderr ===\n{stderr}\n======================");
            }
        }
    }
}

/// Runs `weftline` with arbitrary arguments and environment, returning its
/// output once it exits (with a timeout).
pub async fn run_cli(
    args: &[&str],
    env: &[(&str, &str)],
    wait_timeout: Duration,
) -> std::process::Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_weftline"));
    cmd.args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for (k, v) in env {
        cmd.env(k, v);
    }
    timeout(wait_timeout, cmd.output())
        .await
        .expect("timed out waiting for weftline CLI command")
        .expect("execute weftline binary")
}

// ---------------------------------------------------------------- WebSocket plugin client

/// A `hook.call` request received from core. Keep it to hold the hook, or call
/// [`IncomingHook::reply`] to answer it.
pub struct IncomingHook {
    id: Value,
    pub params: Value,
    tx: mpsc::UnboundedSender<WsMsg>,
    replied: bool,
}

impl IncomingHook {
    pub fn hook_id(&self) -> &str {
        self.params["hook_id"]
            .as_str()
            .expect("hook.call has hook_id")
    }

    /// Sends a JSON-RPC result reply for this `hook.call`.
    pub fn reply(mut self, result: Value) {
        let msg = json!({
            "jsonrpc": "2.0",
            "id": self.id,
            "result": result,
        });
        let _ = self.tx.send(WsMsg::Text(msg.to_string().into()));
        self.replied = true;
    }
}

type PendingMap = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, Value>>>>>;

/// Small JSON-RPC 2.0 WebSocket client for plugins.
pub struct PluginClient {
    next_id: AtomicU64,
    tx: mpsc::UnboundedSender<WsMsg>,
    pending: PendingMap,
    events_rx: mpsc::UnboundedReceiver<Value>,
    hooks_rx: mpsc::UnboundedReceiver<IncomingHook>,
    tasks: Vec<JoinHandle<()>>,
}

impl PluginClient {
    pub async fn connect(ws_url: &str, token: &str) -> Self {
        let mut req = ws_url.into_client_request().expect("valid ws url");
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Bearer {token}")).expect("valid auth header"),
        );

        let (ws, _resp) = timeout(DEFAULT_TIMEOUT, tokio_tungstenite::connect_async(req))
            .await
            .expect("timed out connecting WebSocket")
            .expect("connect WebSocket");

        let (mut sink, mut stream) = ws.split();
        let (tx, mut rx) = mpsc::unbounded_channel::<WsMsg>();
        let (events_tx, events_rx) = mpsc::unbounded_channel::<Value>();
        let (hooks_tx, hooks_rx) = mpsc::unbounded_channel::<IncomingHook>();
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));

        let writer_task = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if sink.send(msg).await.is_err() {
                    break;
                }
            }
        });

        let pending_reader = Arc::clone(&pending);
        let tx_reader = tx.clone();
        let reader_task = tokio::spawn(async move {
            while let Some(frame) = stream.next().await {
                let msg = match frame {
                    Ok(m) => m,
                    Err(_) => break,
                };
                match msg {
                    WsMsg::Text(text) => {
                        let Ok(val) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        let has_method = val.get("method").and_then(Value::as_str);
                        let has_id = val.get("id").filter(|v| !v.is_null());

                        match (has_method, has_id) {
                            // Server-initiated request (e.g. hook.call)
                            (Some("hook.call"), Some(id)) => {
                                let params = val.get("params").cloned().unwrap_or(Value::Null);
                                let _ = hooks_tx.send(IncomingHook {
                                    id: id.clone(),
                                    params,
                                    tx: tx_reader.clone(),
                                    replied: false,
                                });
                            }
                            // Server-initiated notification (e.g. event)
                            (Some("event"), None) => {
                                let params = val.get("params").cloned().unwrap_or(Value::Null);
                                let _ = events_tx.send(params);
                            }
                            // Response to one of our requests
                            (None, Some(id)) => {
                                if let Some(num_id) = id.as_u64() {
                                    let waiter = pending_reader
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&num_id);
                                    if let Some(waiter) = waiter {
                                        if let Some(err) = val.get("error") {
                                            let _ = waiter.send(Err(err.clone()));
                                        } else {
                                            let res =
                                                val.get("result").cloned().unwrap_or(Value::Null);
                                            let _ = waiter.send(Ok(res));
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    WsMsg::Ping(payload) => {
                        let _ = tx_reader.send(WsMsg::Pong(payload));
                    }
                    WsMsg::Close(_) => break,
                    _ => {}
                }
            }
            // Wake any remaining waiters if connection drops.
            pending_reader
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        });

        Self {
            next_id: AtomicU64::new(1),
            tx,
            pending,
            events_rx,
            hooks_rx,
            tasks: vec![writer_task, reader_task],
        }
    }

    pub async fn initialize(&mut self, hooks: &[&str]) -> Value {
        self.request_ok(
            "initialize",
            json!({
                "versions": [1],
                "hooks": hooks,
                "software": "test-plugin/0.1",
            }),
        )
        .await
    }

    pub async fn request(&mut self, method: &str, params: Value) -> Result<Value, Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, resp_tx);

        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        self.tx
            .send(WsMsg::Text(frame.to_string().into()))
            .expect("send ws request");

        timeout(DEFAULT_TIMEOUT, resp_rx)
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for reply to `{method}`"))
            .unwrap_or_else(|_| panic!("connection closed while waiting for `{method}`"))
    }

    pub async fn request_ok(&mut self, method: &str, params: Value) -> Value {
        self.request(method, params)
            .await
            .unwrap_or_else(|err| panic!("RPC `{method}` returned error: {err}"))
    }

    pub async fn subscribe(&mut self, name: &str, filter: Value) -> Value {
        self.request_ok(
            "events.subscribe",
            json!({
                "name": name,
                "filter": filter,
            }),
        )
        .await
    }

    pub async fn start_run(&mut self, params: Value) -> Value {
        self.request_ok("run.start", params).await
    }

    pub async fn next_event(&mut self, wait_timeout: Duration) -> Value {
        timeout(wait_timeout, self.events_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out after {wait_timeout:?} waiting for next event"))
            .expect("event channel closed")
    }

    pub async fn next_event_matching<F>(&mut self, wait_timeout: Duration, mut pred: F) -> Value
    where
        F: FnMut(&Value) -> bool,
    {
        timeout(wait_timeout, async {
            loop {
                let ev = self.events_rx.recv().await.expect("event channel closed");
                if pred(&ev) {
                    return ev;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out after {wait_timeout:?} waiting for matching event"))
    }

    pub async fn next_hook(&mut self, wait_timeout: Duration) -> IncomingHook {
        timeout(wait_timeout, self.hooks_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out after {wait_timeout:?} waiting for hook.call"))
            .expect("hook channel closed")
    }

    pub fn close(mut self) {
        let _ = self.tx.send(WsMsg::Close(None));
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

impl Drop for PluginClient {
    fn drop(&mut self) {
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

// ---------------------------------------------------------------- Extra helpers for crash/isolation/load suites

use std::collections::HashSet;
use std::os::unix::process::ExitStatusExt;

use sqlx::Row;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use testkit::ChatRequest;

impl PluginClient {
    /// Sends a JSON-RPC request and returns `Err(())` if the connection closes
    /// before a reply arrives (e.g. core was SIGKILLed mid-request).
    pub async fn request_or_disconnect(
        &mut self,
        method: &str,
        params: Value,
    ) -> Result<Result<Value, Value>, ()> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, resp_tx);

        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if self.tx.send(WsMsg::Text(frame.to_string().into())).is_err() {
            return Err(());
        }

        match timeout(DEFAULT_TIMEOUT, resp_rx).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(_)) => Err(()),
            Err(_) => panic!("timed out waiting for reply to `{method}`"),
        }
    }

    pub async fn ack(&mut self, name: &str, cursor: u64) {
        self.request_ok(
            "events.ack",
            json!({
                "name": name,
                "cursor": cursor,
            }),
        )
        .await;
    }

    pub async fn try_next_event(&mut self, wait_timeout: Duration) -> Option<Value> {
        match timeout(wait_timeout, self.events_rx.recv()).await {
            Ok(Some(ev)) => Some(ev),
            Ok(None) | Err(_) => None,
        }
    }

    pub async fn try_next_hook(&mut self, wait_timeout: Duration) -> Option<IncomingHook> {
        match timeout(wait_timeout, self.hooks_rx.recv()).await {
            Ok(Some(h)) => Some(h),
            Ok(None) | Err(_) => None,
        }
    }
}

/// WebSocket plugin client that also records every raw text frame received.
pub struct RawPluginClient {
    next_id: AtomicU64,
    tx: mpsc::UnboundedSender<WsMsg>,
    pending: PendingMap,
    events_rx: mpsc::UnboundedReceiver<Value>,
    raw_frames: Arc<Mutex<Vec<String>>>,
    tasks: Vec<JoinHandle<()>>,
}

impl RawPluginClient {
    pub async fn connect(ws_url: &str, token: &str) -> Self {
        let mut req = ws_url.into_client_request().expect("valid ws url");
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Bearer {token}")).expect("valid auth header"),
        );

        let (ws, _resp) = timeout(DEFAULT_TIMEOUT, tokio_tungstenite::connect_async(req))
            .await
            .expect("timed out connecting RawPluginClient WebSocket")
            .expect("connect RawPluginClient WebSocket");

        let (mut sink, mut stream) = ws.split();
        let (tx, mut rx) = mpsc::unbounded_channel::<WsMsg>();
        let (events_tx, events_rx) = mpsc::unbounded_channel::<Value>();
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let raw_frames: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

        let writer_task = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if sink.send(msg).await.is_err() {
                    break;
                }
            }
        });

        let pending_reader = Arc::clone(&pending);
        let raw_reader = Arc::clone(&raw_frames);
        let tx_reader = tx.clone();
        let reader_task = tokio::spawn(async move {
            while let Some(frame) = stream.next().await {
                let msg = match frame {
                    Ok(m) => m,
                    Err(_) => break,
                };
                match msg {
                    WsMsg::Text(text) => {
                        let s = text.to_string();
                        raw_reader
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(s.clone());
                        let Ok(val) = serde_json::from_str::<Value>(&s) else {
                            continue;
                        };
                        let has_method = val.get("method").and_then(Value::as_str);
                        let has_id = val.get("id").filter(|v| !v.is_null());

                        match (has_method, has_id) {
                            (Some("event"), None) => {
                                let params = val.get("params").cloned().unwrap_or(Value::Null);
                                let _ = events_tx.send(params);
                            }
                            (None, Some(id)) => {
                                if let Some(num_id) = id.as_u64() {
                                    let waiter = pending_reader
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&num_id);
                                    if let Some(waiter) = waiter {
                                        if let Some(err) = val.get("error") {
                                            let _ = waiter.send(Err(err.clone()));
                                        } else {
                                            let res =
                                                val.get("result").cloned().unwrap_or(Value::Null);
                                            let _ = waiter.send(Ok(res));
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    WsMsg::Ping(payload) => {
                        let _ = tx_reader.send(WsMsg::Pong(payload));
                    }
                    WsMsg::Close(_) => break,
                    _ => {}
                }
            }
            pending_reader
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        });

        Self {
            next_id: AtomicU64::new(1),
            tx,
            pending,
            events_rx,
            raw_frames,
            tasks: vec![writer_task, reader_task],
        }
    }

    pub async fn request(&mut self, method: &str, params: Value) -> Result<Value, Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, resp_tx);

        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        self.tx
            .send(WsMsg::Text(frame.to_string().into()))
            .expect("send ws request");

        timeout(DEFAULT_TIMEOUT, resp_rx)
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for reply to `{method}`"))
            .unwrap_or_else(|_| panic!("connection closed while waiting for `{method}`"))
    }

    pub async fn initialize(&mut self, hooks: &[&str]) -> Value {
        self.request(
            "initialize",
            json!({
                "versions": [1],
                "hooks": hooks,
                "software": "raw-test-plugin/0.1",
            }),
        )
        .await
        .expect("initialize ok")
    }

    pub async fn subscribe(&mut self, name: &str, filter: Value) -> Value {
        self.request(
            "events.subscribe",
            json!({
                "name": name,
                "filter": filter,
            }),
        )
        .await
        .expect("subscribe ok")
    }

    pub async fn next_event_matching<F>(&mut self, wait_timeout: Duration, mut pred: F) -> Value
    where
        F: FnMut(&Value) -> bool,
    {
        timeout(wait_timeout, async {
            loop {
                let ev = self.events_rx.recv().await.expect("event channel closed");
                if pred(&ev) {
                    return ev;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out after {wait_timeout:?} waiting for matching event"))
    }

    pub async fn try_next_event(&mut self, wait_timeout: Duration) -> Option<Value> {
        match timeout(wait_timeout, self.events_rx.recv()).await {
            Ok(Some(ev)) => Some(ev),
            Ok(None) | Err(_) => None,
        }
    }

    pub fn raw_frames(&self) -> Vec<String> {
        self.raw_frames
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn close(mut self) {
        let _ = self.tx.send(WsMsg::Close(None));
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

impl Drop for RawPluginClient {
    fn drop(&mut self) {
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

/// Asserts the process died by SIGKILL (signal 9) and, if `expected_point` is
/// given, that the named crash point was actually hit.
pub fn assert_killed_by_sigkill(status: ExitStatus, stderr: &str, expected_point: Option<&str>) {
    assert_eq!(
        status.signal(),
        Some(9),
        "expected process to die by SIGKILL (9), got {status:?}\n--- stderr ---\n{stderr}"
    );
    if let Some(point) = expected_point {
        let marker = if point.contains('#') {
            format!("test crash point reached: {point}")
        } else {
            format!("test crash point reached: {point}#1")
        };
        assert!(
            stderr.contains(&marker),
            "expected stderr to contain `{marker}`, meaning crash point was reached\n--- stderr ---\n{stderr}"
        );
    }
}

#[derive(Clone, Debug)]
pub struct DbEvent {
    pub cursor: i64,
    pub kind: String,
    pub agent: String,
    pub session: String,
    pub run_id: Option<String>,
    pub origin_plugin: String,
    pub data: Value,
}

#[derive(Clone, Debug)]
pub struct DbToolCall {
    pub id: String,
    pub run_id: String,
    pub wire_name: String,
    pub status: String,
    pub frozen_arguments: Option<Value>,
    pub result_outcome: Option<String>,
    pub result_text: Option<String>,
}

async fn open_readonly_pool(db_path: &Path) -> sqlx::SqlitePool {
    let opts = SqliteConnectOptions::new()
        .filename(db_path)
        .read_only(true);
    SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .expect("open sqlite db read-only")
}

pub async fn read_all_events(db_path: &Path) -> Vec<DbEvent> {
    let pool = open_readonly_pool(db_path).await;
    let rows = sqlx::query(
        "SELECT cursor, kind, agent, session, run_id, origin_plugin, data_json \
         FROM events ORDER BY cursor ASC",
    )
    .fetch_all(&pool)
    .await
    .expect("query events");
    pool.close().await;
    rows.into_iter()
        .map(|row| {
            let data_json: String = row.get("data_json");
            DbEvent {
                cursor: row.get("cursor"),
                kind: row.get("kind"),
                agent: row.get("agent"),
                session: row.get("session"),
                run_id: row.get("run_id"),
                origin_plugin: row.get("origin_plugin"),
                data: serde_json::from_str(&data_json).unwrap_or(Value::Null),
            }
        })
        .collect()
}

pub async fn read_run_events(db_path: &Path, run_id: &str) -> Vec<DbEvent> {
    read_all_events(db_path)
        .await
        .into_iter()
        .filter(|ev| ev.run_id.as_deref() == Some(run_id))
        .collect()
}

pub async fn read_runs_for_request(
    db_path: &Path,
    plugin: &str,
    request_id: &str,
) -> Vec<(String, String)> {
    let pool = open_readonly_pool(db_path).await;
    let rows = sqlx::query("SELECT id, status FROM runs WHERE plugin = ?1 AND request_id = ?2")
        .bind(plugin)
        .bind(request_id)
        .fetch_all(&pool)
        .await
        .expect("query runs");
    pool.close().await;
    rows.into_iter()
        .map(|row| (row.get("id"), row.get("status")))
        .collect()
}

pub async fn read_tool_calls(db_path: &Path, run_id: &str) -> Vec<DbToolCall> {
    let pool = open_readonly_pool(db_path).await;
    let rows = sqlx::query(
        "SELECT id, run_id, wire_name, status, frozen_arguments_json, result_outcome, result_text \
         FROM tool_calls WHERE run_id = ?1 ORDER BY turn_number ASC, position ASC",
    )
    .bind(run_id)
    .fetch_all(&pool)
    .await
    .expect("query tool_calls");
    pool.close().await;
    rows.into_iter()
        .map(|row| {
            let frozen: Option<String> = row.get("frozen_arguments_json");
            DbToolCall {
                id: row.get("id"),
                run_id: row.get("run_id"),
                wire_name: row.get("wire_name"),
                status: row.get("status"),
                frozen_arguments: frozen.and_then(|s| serde_json::from_str(&s).ok()),
                result_outcome: row.get("result_outcome"),
                result_text: row.get("result_text"),
            }
        })
        .collect()
}

/// Checks that the persisted event log for a single run follows legal protocol
/// state transitions and has exactly one terminal event at the end.
pub fn assert_legal_run_event_order(events: &[DbEvent]) {
    assert!(!events.is_empty(), "run must have at least one event");

    let mut prev_cursor = 0i64;
    let mut state = "init";
    let mut started_calls: HashSet<String> = HashSet::new();
    let mut completed_calls: HashSet<String> = HashSet::new();
    let mut terminal_count = 0usize;

    for ev in events {
        assert!(
            ev.cursor > prev_cursor,
            "cursors must be strictly increasing: {} <= {}",
            ev.cursor,
            prev_cursor
        );
        prev_cursor = ev.cursor;

        assert_eq!(
            terminal_count,
            0,
            "event `{}` appeared after terminal event in {:?}",
            ev.kind,
            events.iter().map(|e| &e.kind).collect::<Vec<_>>()
        );

        match ev.kind.as_str() {
            "run.queued" => {
                assert_eq!(state, "init", "run.queued must be the first event");
                state = "queued";
            }
            "run.started" => {
                assert_eq!(state, "queued", "run.started must follow run.queued");
                state = "running";
            }
            "run.suspended" => {
                assert_eq!(state, "running", "run.suspended must occur while running");
                state = "suspended";
            }
            "run.resumed" => {
                assert_eq!(state, "suspended", "run.resumed must follow run.suspended");
                state = "running";
            }
            "run.steered" => {
                assert_eq!(state, "running", "run.steered must occur while running");
            }
            "model.completed" => {
                assert_eq!(state, "running", "model.completed must occur while running");
            }
            "message.completed" => {
                assert_eq!(
                    state, "running",
                    "message.completed must occur while running"
                );
            }
            "tool.started" => {
                assert_eq!(state, "running", "tool.started must occur while running");
                let call_id = ev.data["call_id"]
                    .as_str()
                    .expect("tool.started has call_id")
                    .to_owned();
                assert!(
                    started_calls.insert(call_id.clone()),
                    "duplicate tool.started for call_id={call_id}"
                );
                assert!(
                    !completed_calls.contains(&call_id),
                    "tool.started after tool.completed for call_id={call_id}"
                );
            }
            "tool.completed" => {
                assert_eq!(state, "running", "tool.completed must occur while running");
                let call_id = ev.data["call_id"]
                    .as_str()
                    .expect("tool.completed has call_id")
                    .to_owned();
                assert!(
                    completed_calls.insert(call_id.clone()),
                    "duplicate tool.completed for call_id={call_id}"
                );
            }
            "run.completed" | "run.failed" | "run.cancelled" => {
                if ev.kind == "run.completed" {
                    assert_eq!(state, "running", "run.completed must occur from running");
                }
                terminal_count += 1;
                state = "terminal";
            }
            other => panic!("unexpected event kind: {other}"),
        }
    }

    assert_eq!(
        terminal_count, 1,
        "run must have exactly one terminal event"
    );
    for call_id in &started_calls {
        assert!(
            completed_calls.contains(call_id),
            "tool.started for call_id={call_id} had no matching tool.completed"
        );
    }
}

/// Checks that no LLM request ever contained an assistant message with
/// unfinished tool_calls (missing matching `tool` responses).
pub fn assert_no_unfinished_tool_calls_in_llm_history(requests: &[ChatRequest]) {
    for (req_idx, req) in requests.iter().enumerate() {
        let mut pending: Vec<String> = Vec::new();
        for msg in &req.messages {
            if msg.is_tool() {
                let id = msg.tool_call_id.as_deref().unwrap_or_default();
                if let Some(pos) = pending.iter().position(|p| p == id) {
                    pending.remove(pos);
                } else {
                    panic!(
                        "LLM request #{req_idx} had unexpected tool_call_id `{id}` not in pending {pending:?}"
                    );
                }
            } else {
                assert!(
                    pending.is_empty(),
                    "LLM request #{req_idx} had unfinished tool calls before next message: {pending:?}"
                );
                if msg.is_assistant() && !msg.tool_calls.is_empty() {
                    pending = msg.tool_calls.iter().map(|c| c.id.clone()).collect();
                }
            }
        }
        assert!(
            pending.is_empty(),
            "LLM request #{req_idx} ended with unfinished tool calls: {pending:?}"
        );
    }
}
