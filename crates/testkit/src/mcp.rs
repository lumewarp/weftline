use std::collections::BTreeMap;
use std::future::Future;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use axum::Router;
use futures_util::future::BoxFuture;
use rmcp::ErrorData;
use rmcp::RoleServer;
use rmcp::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::gate::Gate;

/// Arguments exactly as received from the MCP client.
pub type ToolArguments = serde_json::Map<String, Value>;

/// A tool handler: gets the raw arguments and returns text or a tool error.
pub type ToolHandler =
    Arc<dyn Fn(ToolArguments) -> BoxFuture<'static, Result<String, String>> + Send + Sync>;

/// One content block returned by a fake MCP tool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolContent {
    Text(String),
    Image {
        data_base64: String,
        mime_type: String,
    },
}

impl ToolContent {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(text.into())
    }

    pub fn image(data_base64: impl Into<String>, mime_type: impl Into<String>) -> Self {
        Self::Image {
            data_base64: data_base64.into(),
            mime_type: mime_type.into(),
        }
    }
}

type BlocksHandler = Arc<
    dyn Fn(ToolArguments) -> BoxFuture<'static, Result<Vec<ToolContent>, String>> + Send + Sync,
>;

struct ToolEntry {
    name: String,
    description: Option<String>,
    schema: Arc<ToolArguments>,
    handler: Option<BlocksHandler>,
    delay: Duration,
    gate: Option<Gate>,
    failure: Option<String>,
}

/// Registers one tool on a [`FakeMcp`].
///
/// Finish with [`ToolBuilder::register`].
pub struct ToolBuilder<'a> {
    mcp: &'a FakeMcp,
    entry: ToolEntry,
}

impl ToolBuilder<'_> {
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.entry.description = Some(description.into());
        self
    }

    /// Sets the async handler. An `Err` becomes an MCP tool-level error.
    pub fn handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(ToolArguments) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        self.entry.handler = Some(Arc::new(move |arguments| {
            let fut = handler(arguments);
            Box::pin(async move { fut.await.map(|text| vec![ToolContent::Text(text)]) })
        }));
        self
    }

    /// Sets an async handler that returns arbitrary content blocks (text and/or images).
    pub fn blocks_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(ToolArguments) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<ToolContent>, String>> + Send + 'static,
    {
        self.entry.handler = Some(Arc::new(move |arguments| Box::pin(handler(arguments))));
        self
    }

    /// A handler that always returns the same text.
    pub fn text(self, text: impl Into<String>) -> Self {
        let text = Arc::new(text.into());
        self.handler(move |_arguments| {
            let text = text.clone();
            async move { Ok((*text).clone()) }
        })
    }

    /// A handler that always returns the given content blocks.
    pub fn blocks(self, blocks: Vec<ToolContent>) -> Self {
        let blocks = Arc::new(blocks);
        self.blocks_handler(move |_arguments| {
            let blocks = blocks.clone();
            async move { Ok((*blocks).clone()) }
        })
    }

    /// Makes every call fail, regardless of the handler.
    pub fn fail(mut self, message: impl Into<String>) -> Self {
        self.entry.failure = Some(message.into());
        self
    }

    /// Waits before invoking the handler.
    pub fn delay(mut self, delay: Duration) -> Self {
        self.entry.delay = delay;
        self
    }

    /// Records the call, then blocks until the test opens the gate.
    pub fn gate(mut self, gate: Gate) -> Self {
        self.entry.gate = Some(gate);
        self
    }

    /// Adds the tool to the fake.
    pub fn register(self) {
        let name = self.entry.name.clone();
        self.mcp
            .inner
            .tools
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(name, Arc::new(RwLock::new(self.entry)));
    }
}

/// One recorded tool execution.
#[derive(Clone, Debug)]
pub struct Execution {
    pub tool: String,
    /// Arguments exactly as received.
    pub arguments: ToolArguments,
    /// `weftline/run_id` from the request `_meta`, when it was a string.
    pub run_id: Option<String>,
    /// `weftline/call_id` from the request `_meta`, when it was a string.
    pub call_id: Option<String>,
    /// The complete request `_meta` as received.
    pub meta: ToolArguments,
    pub started_at: Instant,
    /// Set when the execution ends. `None` while the handler is still running,
    /// including when the server is stopped or crashes.
    pub finished_at: Option<Instant>,
    /// True when the request was cancelled before the handler finished.
    pub cancelled: bool,
    pub outcome: Option<ExecutionOutcome>,
    /// Content blocks returned by a successful handler.
    pub content: Vec<ToolContent>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionOutcome {
    Ok(String),
    Error(String),
}

/// A fake MCP server with test-registered tools.
pub struct FakeMcp {
    inner: Arc<Inner>,
    addr: SocketAddr,
    url: String,
    server: Mutex<Option<Running>>,
}

struct Inner {
    tools: RwLock<BTreeMap<String, Arc<RwLock<ToolEntry>>>>,
    executions: Mutex<Vec<Execution>>,
    current: AtomicUsize,
    max: AtomicUsize,
}

struct Running {
    task: tokio::task::JoinHandle<()>,
    shutdown: CancellationToken,
}

impl FakeMcp {
    /// Starts a real `rmcp` Streamable HTTP server on an ephemeral loopback
    /// port, mounted at `/mcp`.
    pub async fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("fake MCP should bind a loopback port");
        let addr = listener
            .local_addr()
            .expect("fake MCP listener should have an address");
        let fake = Self {
            inner: Arc::new(Inner {
                tools: RwLock::new(BTreeMap::new()),
                executions: Mutex::new(Vec::new()),
                current: AtomicUsize::new(0),
                max: AtomicUsize::new(0),
            }),
            addr,
            url: format!("http://{addr}/mcp"),
            server: Mutex::new(None),
        };
        fake.spawn_server(listener);
        fake
    }

    /// The MCP endpoint URL, for example `http://127.0.0.1:1234/mcp`.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Address the fake is listening on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Registers a tool. The schema must be a JSON object.
    pub fn tool(&self, name: impl Into<String>, schema: Value) -> ToolBuilder<'_> {
        let name = name.into();
        let schema = schema
            .as_object()
            .cloned()
            .unwrap_or_else(|| panic!("tool `{name}` schema must be a JSON object"));
        ToolBuilder {
            mcp: self,
            entry: ToolEntry {
                name,
                description: None,
                schema: Arc::new(schema),
                handler: None,
                delay: Duration::ZERO,
                gate: None,
                failure: None,
            },
        }
    }

    /// Every recorded execution, in call order.
    pub fn calls(&self) -> Vec<Execution> {
        self.inner
            .executions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Recorded executions of one tool, in call order.
    pub fn calls_of(&self, tool: &str) -> Vec<Execution> {
        self.calls()
            .into_iter()
            .filter(|execution| execution.tool == tool)
            .collect()
    }

    /// Recorded executions carrying one `weftline/call_id`.
    pub fn executions(&self, call_id: &str) -> Vec<Execution> {
        self.calls()
            .into_iter()
            .filter(|execution| execution.call_id.as_deref() == Some(call_id))
            .collect()
    }

    /// Highest number of tool handlers running at the same time.
    pub fn max_concurrent(&self) -> usize {
        self.inner.max.load(Ordering::SeqCst)
    }

    /// Stops serving. Recordings, tools, and the port are kept for
    /// [`FakeMcp::restart`].
    pub async fn stop(&self) {
        let running = self
            .server
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(running) = running {
            running.shutdown.cancel();
            running.task.abort();
            let _ = running.task.await;
        }
    }

    /// Stops (if needed) and serves again on the same port, with the same
    /// recordings.
    pub async fn restart(&self) {
        self.stop().await;
        let listener = bind_with_retry(self.addr.port()).await;
        self.spawn_server(listener);
    }

    fn spawn_server(&self, listener: TcpListener) {
        let shutdown = CancellationToken::new();
        let handler = McpHandler {
            inner: self.inner.clone(),
        };
        let config = StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true)
            .with_sse_keep_alive(None)
            .with_cancellation_token(shutdown.child_token());
        let service: StreamableHttpService<McpHandler, LocalSessionManager> =
            StreamableHttpService::new(
                move || Ok(handler.clone()),
                Arc::new(LocalSessionManager::default()),
                config,
            );
        let router = Router::new().route_service("/mcp", service);
        let serve_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move { serve_shutdown.cancelled_owned().await })
                .await;
        });
        *self
            .server
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Running { task, shutdown });
    }
}

impl Drop for FakeMcp {
    fn drop(&mut self) {
        let running = self
            .server
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(running) = running {
            running.shutdown.cancel();
            running.task.abort();
        }
    }
}

async fn bind_with_retry(port: u16) -> TcpListener {
    let mut last_error = None;
    for _ in 0..100 {
        match TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
            Ok(listener) => return listener,
            Err(error) if error.kind() == ErrorKind::AddrInUse => last_error = Some(error),
            Err(error) => panic!("failed to bind 127.0.0.1:{port}: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "failed to bind 127.0.0.1:{port} after retries: {}",
        last_error.expect("at least one bind attempt failed")
    );
}

struct Active(Arc<Inner>);

impl Active {
    fn enter(inner: Arc<Inner>) -> Self {
        let current = inner.current.fetch_add(1, Ordering::SeqCst) + 1;
        inner.max.fetch_max(current, Ordering::SeqCst);
        Self(inner)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.0.current.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Inner {
    fn record(&self, execution: Execution) -> usize {
        let mut executions = self
            .executions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        executions.push(execution);
        executions.len() - 1
    }

    fn finish(
        &self,
        index: usize,
        outcome: Option<ExecutionOutcome>,
        content: Vec<ToolContent>,
        cancelled: bool,
    ) {
        let mut executions = self
            .executions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(execution) = executions.get_mut(index) {
            execution.finished_at = Some(Instant::now());
            execution.cancelled = cancelled;
            execution.outcome = outcome;
            execution.content = content;
        }
    }
}

#[derive(Clone)]
struct McpHandler {
    inner: Arc<Inner>,
}

impl ServerHandler for McpHandler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let tools = self
            .inner
            .tools
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .map(|entry| {
                let entry = entry
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let description = entry
                    .description
                    .clone()
                    .unwrap_or_else(|| format!("{} fixture tool", entry.name));
                Tool::new(entry.name.clone(), description, Arc::clone(&entry.schema))
            })
            .collect();
        Ok(ListToolsResult {
            tools,
            ..ListToolsResult::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let name = request.name.to_string();
        let entry = self
            .inner
            .tools
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&name)
            .cloned();
        let Some(entry) = entry else {
            return Err(ErrorData::invalid_params(
                format!("unknown tool: {name}"),
                None,
            ));
        };

        let arguments = request.arguments.unwrap_or_default();
        let meta = context.meta.0.0.clone();
        let run_id = meta
            .get("weftline/run_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let call_id = meta
            .get("weftline/call_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let index = self.inner.record(Execution {
            tool: name,
            arguments: arguments.clone(),
            run_id,
            call_id,
            meta,
            started_at: Instant::now(),
            finished_at: None,
            cancelled: false,
            outcome: None,
            content: Vec::new(),
        });
        let _active = Active::enter(self.inner.clone());

        let (delay, gate, failure, handler) = {
            let entry = entry
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (
                entry.delay,
                entry.gate.clone(),
                entry.failure.clone(),
                entry.handler.clone(),
            )
        };

        if !delay.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = context.ct.cancelled() => {
                    self.inner.finish(index, None, Vec::new(), true);
                    return Ok(tool_error("cancelled"));
                }
            }
        }
        if let Some(gate) = gate {
            tokio::select! {
                _ = gate.wait() => {}
                _ = context.ct.cancelled() => {
                    self.inner.finish(index, None, Vec::new(), true);
                    return Ok(tool_error("cancelled"));
                }
            }
        }
        if let Some(message) = failure {
            self.inner.finish(
                index,
                Some(ExecutionOutcome::Error(message.clone())),
                Vec::new(),
                false,
            );
            return Ok(tool_error(message));
        }
        let Some(handler) = handler else {
            let message = format!("no handler registered for tool `{}`", request.name);
            self.inner.finish(
                index,
                Some(ExecutionOutcome::Error(message.clone())),
                Vec::new(),
                false,
            );
            return Ok(tool_error(message));
        };

        let result = tokio::select! {
            result = handler(arguments) => result,
            _ = context.ct.cancelled() => {
                self.inner.finish(index, None, Vec::new(), true);
                return Ok(tool_error("cancelled"));
            }
        };
        match result {
            Ok(blocks) => {
                let text = blocks
                    .iter()
                    .filter_map(|block| match block {
                        ToolContent::Text(text) => Some(text.as_str()),
                        ToolContent::Image { .. } => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                let mcp_blocks = blocks
                    .iter()
                    .map(|block| match block {
                        ToolContent::Text(text) => ContentBlock::text(text.clone()),
                        ToolContent::Image {
                            data_base64,
                            mime_type,
                        } => ContentBlock::image(data_base64.clone(), mime_type.clone()),
                    })
                    .collect();
                self.inner
                    .finish(index, Some(ExecutionOutcome::Ok(text)), blocks, false);
                Ok(CallToolResult::success(mcp_blocks).into())
            }
            Err(message) => {
                self.inner.finish(
                    index,
                    Some(ExecutionOutcome::Error(message.clone())),
                    Vec::new(),
                    false,
                );
                Ok(CallToolResult::error(vec![ContentBlock::text(message)]).into())
            }
        }
    }
}

fn tool_error(message: impl Into<String>) -> CallToolResponse {
    CallToolResult::error(vec![ContentBlock::text(message.into())]).into()
}
