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

/// Manages a real `rosetta` binary process backed by a temp directory.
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
    /// Creates a harness with `config_yaml` written to `rosetta.yaml` and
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
        let config_path = dir.path().join("rosetta.yaml");
        std::fs::write(&config_path, config_yaml).expect("write rosetta.yaml");
        let db_path = dir.path().join("rosetta.sqlite");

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
        self.addr.expect("rosetta is not started")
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

    /// Starts the `rosetta` binary and waits until it prints
    /// `listening on http://ADDR`.
    pub async fn start(&mut self) -> SocketAddr {
        assert!(self.child.is_none(), "rosetta is already running");
        self.stderr_buf
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.abort_io_tasks();

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rosetta"));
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

        let mut child = cmd.spawn().expect("spawn rosetta binary");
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
                    .expect("read rosetta stdout");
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
                    "rosetta exited before printing listening address (status={status:?})\n--- stderr ---\n{}",
                    self.stderr()
                );
            }
            Err(_) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                panic!(
                    "timed out waiting for rosetta to print listening address\n--- stderr ---\n{}",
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
        let mut child = self.child.take().expect("rosetta is not running");
        self.addr = None;
        child.kill().await.expect("SIGKILL rosetta");
        let status = timeout(DEFAULT_TIMEOUT, child.wait())
            .await
            .expect("timed out waiting for SIGKILLed child")
            .expect("wait on SIGKILLed child");
        self.drain_io_tasks().await;
        status
    }

    /// Sends SIGTERM without waiting for exit. Follow with [`Self::wait_exit`].
    pub fn send_sigterm(&self) {
        let child = self.child.as_ref().expect("rosetta is not running");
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
        let mut child = self.child.take().expect("rosetta is not running");
        self.addr = None;
        let status = match timeout(wait_timeout, child.wait()).await {
            Ok(Ok(status)) => status,
            Ok(Err(err)) => panic!("wait on child failed: {err}"),
            Err(_) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                panic!(
                    "rosetta did not exit by itself within {wait_timeout:?}\n--- stderr ---\n{}",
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
            "stop or kill rosetta before calling restart()"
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
                eprintln!("=== rosetta stderr ===\n{stderr}\n======================");
            }
        }
    }
}

/// Runs `rosetta` with arbitrary arguments and environment, returning its
/// output once it exits (with a timeout).
pub async fn run_cli(
    args: &[&str],
    env: &[(&str, &str)],
    wait_timeout: Duration,
) -> std::process::Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rosetta"));
    cmd.args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for (k, v) in env {
        cmd.env(k, v);
    }
    timeout(wait_timeout, cmd.output())
        .await
        .expect("timed out waiting for rosetta CLI command")
        .expect("execute rosetta binary")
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
