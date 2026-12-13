use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use futures_util::future::join_all;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool as McpTool,
};
use rmcp::service::{Peer, RequestContext};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, RoleServer, ServerHandler};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;
use weftline::ports::{MissingContext, ToolInvocation, ToolProvider};
use weftline::settings::{
    AgentSettings, AgentToolSettings, Bind, Replay, Secret, ToolServerSettings,
};
use weftline::tools::McpTools;
use weftline::types::{
    CallId, Context, ContextKey, ContextValue, InputPart, JsonObject, QualifiedTool, Run, RunId,
    RunStatus, SessionKey, ToolOutcome,
};

#[derive(Clone, Debug)]
struct RecordedCall {
    _tool: String,
    arguments: JsonObject,
    run_id: Option<String>,
    call_id: Option<String>,
}

struct MockState {
    tools: Mutex<Vec<McpTool>>,
    calls: Mutex<Vec<RecordedCall>>,
    call_count: AtomicUsize,
    cancel_observed: Notify,
    call_started: Notify,
    peers: Mutex<Vec<Peer<RoleServer>>>,
    /// Optional delay for `concurrent_echo`.
    echo_delay: Mutex<Duration>,
}

impl MockState {
    fn new(tools: Vec<McpTool>) -> Arc<Self> {
        Arc::new(Self {
            tools: Mutex::new(tools),
            calls: Mutex::new(Vec::new()),
            call_count: AtomicUsize::new(0),
            cancel_observed: Notify::new(),
            call_started: Notify::new(),
            peers: Mutex::new(Vec::new()),
            echo_delay: Mutex::new(Duration::ZERO),
        })
    }

    fn record(&self, req: &CallToolRequestParams, ctx: &RequestContext<RoleServer>) {
        self.call_count.fetch_add(1, Ordering::SeqCst);
        let run_id = ctx
            .meta
            .get("weftline/run_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let call_id = ctx
            .meta
            .get("weftline/call_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        self.calls.lock().unwrap().push(RecordedCall {
            _tool: req.name.to_string(),
            arguments: req.arguments.clone().unwrap_or_default(),
            run_id,
            call_id,
        });
    }
}

#[derive(Clone)]
struct MockMcpServer {
    state: Arc<MockState>,
}

impl ServerHandler for MockMcpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_tool_list_changed()
                .build(),
        )
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        self.state.peers.lock().unwrap().push(context.peer.clone());
        let tools = self.state.tools.lock().unwrap().clone();
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        self.state.record(&request, &context);
        let args = request.arguments.clone().unwrap_or_default();

        match request.name.as_ref() {
            "echo" => {
                let delay = *self.state.echo_delay.lock().unwrap();
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let payload = serde_json::to_string(&Value::Object(args)).unwrap();
                Ok(CallToolResult::success(vec![ContentBlock::text(payload)]).into())
            }
            "is_error_tool" => {
                Ok(CallToolResult::error(vec![ContentBlock::text("boom from tool")]).into())
            }
            "rpc_error_tool" => Err(ErrorData::invalid_params("bad params from server", None)),
            "rich_content" => {
                let mut res = CallToolResult::success(vec![
                    ContentBlock::text("line one"),
                    ContentBlock::image("AAAA", "image/png"),
                    ContentBlock::text("line two"),
                ]);
                res.structured_content = Some(json!({"ignored": true}));
                Ok(res.into())
            }
            "structured_only" => {
                let mut res = CallToolResult::success(vec![]);
                res.structured_content = Some(json!({"count": 42}));
                Ok(res.into())
            }
            "slow_finish" => {
                self.state.call_started.notify_waiters();
                tokio::time::sleep(Duration::from_millis(40)).await;
                Ok(
                    CallToolResult::success(vec![ContentBlock::text("finished inside grace")])
                        .into(),
                )
            }
            "hang" => {
                self.state.call_started.notify_waiters();
                context.ct.cancelled().await;
                self.state.cancel_observed.notify_waiters();
                // Stay open past cancel_grace so client hits grace timeout.
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(CallToolResult::success(vec![ContentBlock::text("too late")]).into())
            }
            "block_forever" => {
                self.state.call_started.notify_waiters();
                std::future::pending::<()>().await;
                unreachable!()
            }
            other => Err(ErrorData::invalid_params(
                format!("unknown tool {other}"),
                None,
            )),
        }
    }
}

struct RunningMockServer {
    addr: SocketAddr,
    state: Arc<MockState>,
    ct: CancellationToken,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<()>,
}

impl RunningMockServer {
    async fn start(tools: Vec<McpTool>) -> Self {
        Self::start_on(SocketAddr::from(([127, 0, 0, 1], 0)), tools, None).await
    }

    async fn start_with_auth(tools: Vec<McpTool>, expected_token: String) -> Self {
        Self::start_on(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            tools,
            Some(expected_token),
        )
        .await
    }

    async fn start_with_cancel_delay(tools: Vec<McpTool>, cancel_delay: Duration) -> Self {
        Self::start_full(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            tools,
            None,
            Some(cancel_delay),
        )
        .await
    }

    async fn start_on(
        bind_addr: SocketAddr,
        tools: Vec<McpTool>,
        expected_token: Option<String>,
    ) -> Self {
        Self::start_full(bind_addr, tools, expected_token, None).await
    }

    async fn start_full(
        bind_addr: SocketAddr,
        tools: Vec<McpTool>,
        expected_token: Option<String>,
        cancel_delay: Option<Duration>,
    ) -> Self {
        let state = MockState::new(tools);
        let svc_state = Arc::clone(&state);
        let ct = CancellationToken::new();
        let mut server_cfg = StreamableHttpServerConfig::default();
        server_cfg.cancellation_token = ct.child_token();
        let service = StreamableHttpService::new(
            move || {
                Ok(MockMcpServer {
                    state: Arc::clone(&svc_state),
                })
            },
            Arc::new(LocalSessionManager::default()),
            server_cfg,
        );

        let app = if let Some(delay) = cancel_delay {
            Router::new()
                .route_service("/mcp", service)
                .layer(axum::middleware::from_fn(
                    move |req: axum::http::Request<axum::body::Body>,
                          next: axum::middleware::Next| {
                        async move {
                            let (parts, body) = req.into_parts();
                            let bytes = axum::body::to_bytes(body, 1024 * 1024)
                                .await
                                .unwrap_or_default();
                            if std::str::from_utf8(&bytes)
                                .is_ok_and(|s| s.contains("notifications/cancelled"))
                            {
                                tokio::time::sleep(delay).await;
                            }
                            let req = axum::http::Request::from_parts(
                                parts,
                                axum::body::Body::from(bytes),
                            );
                            next.run(req).await
                        }
                    },
                ))
        } else if let Some(token) = expected_token {
            let expected = format!("Bearer {token}");
            Router::new()
                .route_service("/mcp", service)
                .layer(axum::middleware::from_fn(
                    move |req: axum::http::Request<axum::body::Body>,
                          next: axum::middleware::Next| {
                        let expected = expected.clone();
                        async move {
                            let auth = req
                                .headers()
                                .get(axum::http::header::AUTHORIZATION)
                                .and_then(|v| v.to_str().ok());
                            if auth != Some(expected.as_str()) {
                                return axum::http::Response::builder()
                                    .status(axum::http::StatusCode::UNAUTHORIZED)
                                    .body(axum::body::Body::empty())
                                    .unwrap();
                            }
                            next.run(req).await
                        }
                    },
                ))
        } else {
            Router::new().route_service("/mcp", service)
        };

        let listener = TcpListener::bind(bind_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        Self {
            addr,
            state,
            ct,
            shutdown_tx: Some(shutdown_tx),
            join,
        }
    }

    fn url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }

    async fn stop(mut self) {
        self.ct.cancel();
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(2), &mut self.join).await;
        self.join.abort();
    }

    fn kill_immediately(self) {
        self.ct.cancel();
        self.join.abort();
    }
}

fn make_tool(name: &str, schema: Value) -> McpTool {
    let obj = schema.as_object().unwrap().clone();
    McpTool::new(name.to_owned(), format!("desc for {name}"), Arc::new(obj))
}

fn default_tools() -> Vec<McpTool> {
    vec![
        make_tool(
            "echo",
            json!({
                "type": "object",
                "properties": {
                    "msg": { "type": "string" },
                    "user_id": { "type": "string" },
                    "session_id": { "type": "string" },
                    "run_id": { "type": "string" },
                    "region": { "type": "string" },
                    "secret_workspace": { "type": "string" }
                },
                "required": ["msg", "user_id", "secret_workspace"]
            }),
        ),
        make_tool(
            "secret_unlisted",
            json!({
                "type": "object",
                "properties": { "x": { "type": "string" } }
            }),
        ),
        make_tool(
            "is_error_tool",
            json!({ "type": "object", "properties": {} }),
        ),
        make_tool(
            "rpc_error_tool",
            json!({ "type": "object", "properties": {} }),
        ),
        make_tool(
            "rich_content",
            json!({ "type": "object", "properties": {} }),
        ),
        make_tool(
            "structured_only",
            json!({ "type": "object", "properties": {} }),
        ),
        make_tool("hang", json!({ "type": "object", "properties": {} })),
        make_tool("slow_finish", json!({ "type": "object", "properties": {} })),
        make_tool(
            "block_forever",
            json!({ "type": "object", "properties": {} }),
        ),
    ]
}

fn server_cfg(url: String, timeout: Duration) -> ToolServerSettings {
    ToolServerSettings {
        url,
        token: None,
        timeout,
    }
}

fn agent_cfg(tools: BTreeMap<QualifiedTool, AgentToolSettings>) -> AgentSettings {
    AgentSettings {
        model: "main".to_owned(),
        prompt: String::new(),
        max_turns: 10,
        history_runs: 10,
        max_tool_result_bytes: 65536,
        tools,
        hooks: Vec::new(),
    }
}

fn tool_cfg(bind: BTreeMap<String, Bind>, timeout: Option<Duration>) -> AgentToolSettings {
    AgentToolSettings {
        replay: Replay::Unsafe,
        bind,
        timeout,
    }
}

fn sample_run(context: Context) -> Run {
    Run {
        id: RunId("run_test_1".to_owned()),
        seq: 1,
        agent: "bot".to_owned(),
        session: SessionKey {
            plugin: "discord".to_owned(),
            name: "chan-42".to_owned(),
        },
        input: vec![InputPart::Text {
            text: "hi".to_owned(),
        }],
        context,
        status: RunStatus::Running,
    }
}

fn qt(server: &str, tool: &str) -> QualifiedTool {
    QualifiedTool {
        server: server.to_owned(),
        tool: tool.to_owned(),
    }
}

#[tokio::test]
async fn bind_all_forms_overwrite_omit_and_meta() {
    let srv = RunningMockServer::start(default_tools()).await;

    let mut bind = BTreeMap::new();
    bind.insert(
        "user_id".to_owned(),
        Bind::Context(ContextKey::new("discord", "user_id")),
    );
    bind.insert("session_id".to_owned(), Bind::SessionId);
    bind.insert("run_id".to_owned(), Bind::RunId);
    bind.insert(
        "region".to_owned(),
        Bind::Value(ContextValue::Text("tw".to_owned())),
    );
    bind.insert("secret_workspace".to_owned(), Bind::Omit);

    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv.url(), Duration::from_secs(5)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([(qt("s1", "echo"), tool_cfg(bind, None))])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));

    // Verify specs strip every bound key (including Omit) from properties and required.
    let specs = provider.specs("bot").await;
    assert_eq!(specs.len(), 1);
    let spec = &specs[0];
    assert_eq!(spec.wire_name, "s1__echo");
    let props = spec.parameters["properties"].as_object().unwrap();
    assert_eq!(props.len(), 1);
    assert!(props.contains_key("msg"));
    let req = spec.parameters["required"].as_array().unwrap();
    assert_eq!(req, &vec![json!("msg")]);

    // Verify bound() resolves all 4 non-Omit forms and leaves Omit absent.
    let mut ctx = Context::new();
    ctx.insert(
        ContextKey::new("discord", "user_id"),
        ContextValue::Text("u-99".to_owned()),
    );
    let run = sample_run(ctx);
    let bound = provider.bound("bot", &qt("s1", "echo"), &run).unwrap();
    assert_eq!(bound.get("user_id"), Some(&json!("u-99")));
    assert_eq!(bound.get("session_id"), Some(&json!("discord/chan-42")));
    assert_eq!(bound.get("run_id"), Some(&json!("run_test_1")));
    assert_eq!(bound.get("region"), Some(&json!("tw")));
    assert!(!bound.contains_key("secret_workspace"));

    // Model attempts to overwrite a bound key AND set an Omit key.
    let mut model_args = JsonObject::new();
    model_args.insert("msg".to_owned(), json!("hello"));
    model_args.insert("user_id".to_owned(), json!("attacker"));
    model_args.insert("secret_workspace".to_owned(), json!("evil-ws"));

    let res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "echo"),
                run_id: RunId("run_abc".to_owned()),
                call_id: CallId("call_xyz".to_owned()),
                arguments: model_args,
                bound,
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;

    assert_eq!(res.outcome, ToolOutcome::Ok);

    let recorded = srv.state.calls.lock().unwrap().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].arguments.get("msg"), Some(&json!("hello")));
    assert_eq!(recorded[0].arguments.get("user_id"), Some(&json!("u-99")));
    assert_eq!(
        recorded[0].arguments.get("session_id"),
        Some(&json!("discord/chan-42"))
    );
    assert_eq!(
        recorded[0].arguments.get("run_id"),
        Some(&json!("run_test_1"))
    );
    assert_eq!(recorded[0].arguments.get("region"), Some(&json!("tw")));
    assert!(!recorded[0].arguments.contains_key("secret_workspace"));
    assert_eq!(recorded[0].run_id.as_deref(), Some("run_abc"));
    assert_eq!(recorded[0].call_id.as_deref(), Some("call_xyz"));

    srv.stop().await;
}

#[tokio::test]
async fn missing_context_key_returns_error() {
    let mut bind = BTreeMap::new();
    bind.insert(
        "user_id".to_owned(),
        Bind::Context(ContextKey::new("discord", "user_id")),
    );
    let servers = BTreeMap::new();
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([(qt("s1", "echo"), tool_cfg(bind, None))])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));
    let run = sample_run(Context::new());
    let err = provider.bound("bot", &qt("s1", "echo"), &run).unwrap_err();
    assert_eq!(err, MissingContext(ContextKey::new("discord", "user_id")));
}

#[tokio::test]
async fn schema_stripping_combinators_and_refuse_to_offer() {
    let tools = vec![
        // Bound param inside top-level allOf / anyOf / oneOf -> stripped cleanly.
        make_tool(
            "combinator_ok",
            json!({
                "type": "object",
                "properties": { "q": { "type": "string" } },
                "allOf": [{
                    "type": "object",
                    "properties": { "tenant": { "type": "string" }, "limit": { "type": "integer" } },
                    "required": ["tenant", "limit"]
                }],
                "anyOf": [{
                    "type": "object",
                    "properties": { "secret": { "type": "string" } },
                    "required": ["secret"]
                }]
            }),
        ),
        // Bound param does not exist in schema -> refused.
        make_tool(
            "missing_bound",
            json!({
                "type": "object",
                "properties": { "q": { "type": "string" } }
            }),
        ),
        // Top-level $ref -> refused when bind is non-empty.
        make_tool(
            "ref_tool",
            json!({
                "$ref": "#/$defs/Args",
                "properties": { "tenant": { "type": "string" } }
            }),
        ),
        // Nested combinator inside allOf -> refused.
        make_tool(
            "nested_comb",
            json!({
                "type": "object",
                "properties": { "tenant": { "type": "string" } },
                "allOf": [{
                    "anyOf": [{ "properties": { "x": { "type": "string" } } }]
                }]
            }),
        ),
    ];

    let srv = RunningMockServer::start(tools).await;

    let mut bind_comb = BTreeMap::new();
    bind_comb.insert(
        "tenant".to_owned(),
        Bind::Value(ContextValue::Text("t1".to_owned())),
    );
    bind_comb.insert("secret".to_owned(), Bind::Omit);

    let bind_tenant = BTreeMap::from([(
        "tenant".to_owned(),
        Bind::Value(ContextValue::Text("t1".to_owned())),
    )]);

    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv.url(), Duration::from_secs(5)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([
            (qt("s1", "combinator_ok"), tool_cfg(bind_comb, None)),
            (
                qt("s1", "missing_bound"),
                tool_cfg(bind_tenant.clone(), None),
            ),
            (qt("s1", "ref_tool"), tool_cfg(bind_tenant.clone(), None)),
            (qt("s1", "nested_comb"), tool_cfg(bind_tenant, None)),
        ])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));
    let specs = provider.specs("bot").await;

    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].tool, qt("s1", "combinator_ok"));
    let all_of_0 = &specs[0].parameters["allOf"][0];
    assert!(
        !all_of_0["properties"]
            .as_object()
            .unwrap()
            .contains_key("tenant")
    );
    assert!(
        all_of_0["properties"]
            .as_object()
            .unwrap()
            .contains_key("limit")
    );
    assert_eq!(all_of_0["required"], json!(["limit"]));
    let any_of_0 = &specs[0].parameters["anyOf"][0];
    assert!(
        !any_of_0["properties"]
            .as_object()
            .unwrap()
            .contains_key("secret")
    );
    assert_eq!(any_of_0["required"], json!([]));

    srv.stop().await;
}

#[tokio::test]
async fn allowlist_missing_tool_and_wire_name_validation() {
    let tools = vec![
        make_tool("allowed", json!({ "type": "object", "properties": {} })),
        make_tool("not_allowed", json!({ "type": "object", "properties": {} })),
        make_tool("bad.name", json!({ "type": "object", "properties": {} })),
        make_tool(
            "very_long_tool_name_that_exceeds_sixty_four_characters_total_1234567890",
            json!({ "type": "object", "properties": {} }),
        ),
        make_tool("b__c", json!({ "type": "object", "properties": {} })),
    ];
    let srv_a = RunningMockServer::start(tools).await;
    let srv_ab = RunningMockServer::start(vec![make_tool(
        "c",
        json!({ "type": "object", "properties": {} }),
    )])
    .await;

    let servers = BTreeMap::from([
        (
            "a".to_owned(),
            server_cfg(srv_a.url(), Duration::from_secs(5)),
        ),
        (
            "a__b".to_owned(),
            server_cfg(srv_ab.url(), Duration::from_secs(5)),
        ),
    ]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([
            (qt("a", "allowed"), tool_cfg(BTreeMap::new(), None)),
            (
                qt("a", "missing_on_server"),
                tool_cfg(BTreeMap::new(), None),
            ),
            (qt("a", "bad.name"), tool_cfg(BTreeMap::new(), None)),
            (
                qt(
                    "a",
                    "very_long_tool_name_that_exceeds_sixty_four_characters_total_1234567890",
                ),
                tool_cfg(BTreeMap::new(), None),
            ),
            // Duplicate wire_name: `a__b__c` from both `a.b__c` and `a__b.c`.
            (qt("a", "b__c"), tool_cfg(BTreeMap::new(), None)),
            (qt("a__b", "c"), tool_cfg(BTreeMap::new(), None)),
        ])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));
    let specs = provider.specs("bot").await;

    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].tool, qt("a", "allowed"));
    assert_eq!(specs[0].wire_name, "a__allowed");

    // Calling an unlisted tool is refused locally without hitting the server.
    let res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("a", "not_allowed"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(res.outcome, ToolOutcome::Error);
    assert_eq!(srv_a.state.call_count.load(Ordering::SeqCst), 0);

    srv_a.stop().await;
    srv_ab.stop().await;
}

#[tokio::test]
async fn is_error_rpc_error_and_result_formatting() {
    let srv = RunningMockServer::start(default_tools()).await;
    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv.url(), Duration::from_secs(5)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([
            (qt("s1", "is_error_tool"), tool_cfg(BTreeMap::new(), None)),
            (qt("s1", "rpc_error_tool"), tool_cfg(BTreeMap::new(), None)),
            (qt("s1", "rich_content"), tool_cfg(BTreeMap::new(), None)),
            (qt("s1", "structured_only"), tool_cfg(BTreeMap::new(), None)),
        ])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));

    let res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "is_error_tool"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(res.outcome, ToolOutcome::Error);
    assert_eq!(res.text, "boom from tool");

    let res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "rpc_error_tool"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(res.outcome, ToolOutcome::Error);
    assert!(res.text.contains("bad params from server"));

    let res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "rich_content"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(res.outcome, ToolOutcome::Ok);
    assert_eq!(res.text, "line one\n[image image/png omitted]\nline two");

    let res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "structured_only"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(res.outcome, ToolOutcome::Ok);
    assert_eq!(res.text, r#"{"count":42}"#);

    srv.stop().await;
}

#[tokio::test]
async fn timeout_gives_unknown_and_server_sees_cancellation() {
    let srv = RunningMockServer::start(default_tools()).await;
    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv.url(), Duration::from_secs(5)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([(
            qt("s1", "hang"),
            tool_cfg(BTreeMap::new(), Some(Duration::from_millis(150))),
        )])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));
    let cancel_notified = srv.state.cancel_observed.notified();

    let res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "hang"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;

    assert_eq!(res.outcome, ToolOutcome::Unknown);
    assert!(res.text.contains("timed out"));

    tokio::time::timeout(Duration::from_secs(2), cancel_notified)
        .await
        .expect("server must observe cancellation on timeout");

    srv.stop().await;
}

#[tokio::test]
async fn server_killed_during_call_gives_unknown() {
    let srv = RunningMockServer::start(default_tools()).await;
    // Use a long tool timeout (30s) so we prove the call ends promptly due to
    // the server dying, not because of a timeout.
    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv.url(), Duration::from_secs(30)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([(
            qt("s1", "block_forever"),
            tool_cfg(BTreeMap::new(), None),
        )])),
    )]);

    let provider = Arc::new(McpTools::new(&servers, &agents, Duration::from_millis(200)));
    // Ensure connected first.
    let _ = provider.specs("bot").await;

    let started = srv.state.call_started.notified();
    let call_provider = Arc::clone(&provider);
    let call_task = tokio::spawn(async move {
        call_provider
            .call(
                ToolInvocation {
                    agent: "bot".to_owned(),
                    tool: qt("s1", "block_forever"),
                    run_id: RunId::generate(),
                    call_id: CallId::generate(),
                    arguments: JsonObject::new(),
                    bound: JsonObject::new(),
                    accept_images: false,
                },
                &CancellationToken::new(),
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), started)
        .await
        .expect("tool should have started on server");

    srv.kill_immediately();

    let res = tokio::time::timeout(Duration::from_secs(2), call_task)
        .await
        .expect("call should complete promptly after server dies")
        .unwrap();
    assert_eq!(res.outcome, ToolOutcome::Unknown);
}

#[tokio::test]
async fn server_down_gives_error_and_does_not_affect_other_server() {
    // Allocate a free port then immediately drop the listener so connection is refused.
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let live_srv = RunningMockServer::start(default_tools()).await;

    let servers = BTreeMap::from([
        (
            "dead".to_owned(),
            server_cfg(format!("http://{dead_addr}/mcp"), Duration::from_secs(2)),
        ),
        (
            "live".to_owned(),
            server_cfg(live_srv.url(), Duration::from_secs(5)),
        ),
    ]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([
            (qt("dead", "echo"), tool_cfg(BTreeMap::new(), None)),
            (qt("live", "echo"), tool_cfg(BTreeMap::new(), None)),
        ])),
    )]);

    // Constructor must not block or fail because `dead` is down.
    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));

    let specs = provider.specs("bot").await;
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].tool, qt("live", "echo"));

    // Calling the down server returns Error (certainly did not run).
    let dead_res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("dead", "echo"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(dead_res.outcome, ToolOutcome::Error);

    // Calling the live server succeeds unaffected.
    let mut args = JsonObject::new();
    args.insert("msg".to_owned(), json!("ok"));
    let live_res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("live", "echo"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: args,
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(live_res.outcome, ToolOutcome::Ok);
    assert_eq!(live_srv.state.call_count.load(Ordering::SeqCst), 1);

    live_srv.stop().await;
}

#[tokio::test]
async fn server_restarted_between_calls_works_without_rebuilding() {
    let srv1 = RunningMockServer::start(default_tools()).await;
    let addr = srv1.addr;

    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv1.url(), Duration::from_secs(5)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([
            (qt("s1", "echo"), tool_cfg(BTreeMap::new(), None)),
            (qt("s1", "is_error_tool"), tool_cfg(BTreeMap::new(), None)),
        ])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));

    let res1 = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "echo"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::from_iter([("msg".to_owned(), json!("first"))]),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(res1.outcome, ToolOutcome::Ok);
    assert!(res1.text.contains("first"));

    // Stop server 1 and start a brand-new server 2 on the same address (empty session store)
    // with only `echo` (without `is_error_tool`) so we also verify tools/list refreshes on reconnect.
    srv1.stop().await;
    let srv2 = RunningMockServer::start_on(
        addr,
        vec![make_tool(
            "echo",
            json!({ "type": "object", "properties": { "msg": { "type": "string" } } }),
        )],
        None,
    )
    .await;

    let res2 = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "echo"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::from_iter([("msg".to_owned(), json!("second"))]),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(res2.outcome, ToolOutcome::Ok);
    assert!(res2.text.contains("second"));
    assert_eq!(srv2.state.call_count.load(Ordering::SeqCst), 1);

    // tools/list cache must have been refreshed on reconnect.
    let specs = provider.specs("bot").await;
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].tool, qt("s1", "echo"));

    srv2.stop().await;
}

#[tokio::test]
async fn cancel_with_and_without_result_inside_grace() {
    // Case 1: result arrives after `cancel` fires and within `cancel_grace`.
    // Delay `notifications/cancelled` delivery by 120ms so the server finishes
    // `slow_finish` (40ms) and sends its result before rmcp's server drops the
    // cancelled response, proving the client keeps reading during `cancel_grace`.
    let srv_fast =
        RunningMockServer::start_with_cancel_delay(default_tools(), Duration::from_millis(120))
            .await;
    let servers1 = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv_fast.url(), Duration::from_secs(10)),
    )]);
    let agents1 = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([(
            qt("s1", "slow_finish"),
            tool_cfg(BTreeMap::new(), None),
        )])),
    )]);
    let provider1 = Arc::new(McpTools::new(
        &servers1,
        &agents1,
        Duration::from_millis(300),
    ));
    let _ = provider1.specs("bot").await;

    let cancel1 = CancellationToken::new();
    let started1 = srv_fast.state.call_started.notified();
    let p1 = Arc::clone(&provider1);
    let c1 = cancel1.clone();
    let task1 = tokio::spawn(async move {
        p1.call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "slow_finish"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &c1,
        )
        .await
    });

    tokio::time::timeout(Duration::from_secs(2), started1)
        .await
        .expect("slow_finish should start");
    cancel1.cancel();

    let res1 = tokio::time::timeout(Duration::from_secs(2), task1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res1.outcome, ToolOutcome::Ok, "res1={res1:?}");
    assert_eq!(res1.text, "finished inside grace");
    drop(provider1);
    srv_fast.stop().await;

    // Case 2: server observes cancellation but does NOT finish within cancel_grace -> Unknown.
    let srv = RunningMockServer::start(default_tools()).await;
    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv.url(), Duration::from_secs(10)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([(
            qt("s1", "hang"),
            tool_cfg(BTreeMap::new(), None),
        )])),
    )]);
    let provider = Arc::new(McpTools::new(&servers, &agents, Duration::from_millis(200)));
    let _ = provider.specs("bot").await;

    let cancel2 = CancellationToken::new();
    let started2 = srv.state.call_started.notified();
    let cancel_seen = srv.state.cancel_observed.notified();
    let p2 = Arc::clone(&provider);
    let c2 = cancel2.clone();
    let task2 = tokio::spawn(async move {
        p2.call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "hang"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::new(),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &c2,
        )
        .await
    });

    tokio::time::timeout(Duration::from_secs(2), started2)
        .await
        .expect("hang should start");
    cancel2.cancel();

    tokio::time::timeout(Duration::from_secs(2), cancel_seen)
        .await
        .expect("server must observe cancellation");

    let res2 = tokio::time::timeout(Duration::from_secs(2), task2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res2.outcome, ToolOutcome::Unknown);

    drop(provider);
    srv.stop().await;
}

#[tokio::test]
async fn twenty_concurrent_calls() {
    let srv = RunningMockServer::start(default_tools()).await;
    *srv.state.echo_delay.lock().unwrap() = Duration::from_millis(20);

    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv.url(), Duration::from_secs(10)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([(
            qt("s1", "echo"),
            tool_cfg(BTreeMap::new(), None),
        )])),
    )]);

    let provider = Arc::new(McpTools::new(&servers, &agents, Duration::from_millis(200)));

    let futs = (0..20).map(|i| {
        let p = Arc::clone(&provider);
        async move {
            let res = p
                .call(
                    ToolInvocation {
                        agent: "bot".to_owned(),
                        tool: qt("s1", "echo"),
                        run_id: RunId(format!("run_{i}")),
                        call_id: CallId(format!("call_{i}")),
                        arguments: JsonObject::from_iter([(
                            "msg".to_owned(),
                            json!(format!("m-{i}")),
                        )]),
                        bound: JsonObject::new(),
                        accept_images: false,
                    },
                    &CancellationToken::new(),
                )
                .await;
            (i, res)
        }
    });

    let results = join_all(futs).await;
    assert_eq!(results.len(), 20);
    for (i, res) in results {
        assert_eq!(
            res.outcome,
            ToolOutcome::Ok,
            "call {i} failed: {}",
            res.text
        );
        assert!(
            res.text.contains(&format!("m-{i}")),
            "call {i} got unexpected text: {}",
            res.text
        );
    }
    assert_eq!(srv.state.call_count.load(Ordering::SeqCst), 20);

    srv.stop().await;
}

#[tokio::test]
async fn tools_list_changed_notification_refreshes_cache() {
    let srv = RunningMockServer::start(vec![make_tool(
        "echo",
        json!({ "type": "object", "properties": {} }),
    )])
    .await;

    let servers = BTreeMap::from([(
        "s1".to_owned(),
        server_cfg(srv.url(), Duration::from_secs(5)),
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([
            (qt("s1", "echo"), tool_cfg(BTreeMap::new(), None)),
            (qt("s1", "is_error_tool"), tool_cfg(BTreeMap::new(), None)),
        ])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));

    let specs1 = provider.specs("bot").await;
    assert_eq!(specs1.len(), 1);
    assert_eq!(specs1[0].tool, qt("s1", "echo"));

    // Add a new tool on the server and notify the client.
    srv.state.tools.lock().unwrap().push(make_tool(
        "is_error_tool",
        json!({ "type": "object", "properties": {} }),
    ));
    let peers = srv.state.peers.lock().unwrap().clone();
    assert!(!peers.is_empty());
    for peer in peers {
        let _ = peer.notify_tool_list_changed().await;
    }

    // Wait briefly for the background task to process the notification and refresh.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let specs = provider.specs("bot").await;
        if specs.len() == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "tools/list cache did not refresh after notifications/tools/list_changed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    srv.stop().await;
}

#[tokio::test]
async fn bearer_token_authentication_is_sent() {
    let srv =
        RunningMockServer::start_with_auth(default_tools(), "super-secret-token".to_owned()).await;

    let servers = BTreeMap::from([(
        "s1".to_owned(),
        ToolServerSettings {
            url: srv.url(),
            token: Some(Secret::new("super-secret-token")),
            timeout: Duration::from_secs(5),
        },
    )]);
    let agents = BTreeMap::from([(
        "bot".to_owned(),
        agent_cfg(BTreeMap::from([(
            qt("s1", "echo"),
            tool_cfg(BTreeMap::new(), None),
        )])),
    )]);

    let provider = McpTools::new(&servers, &agents, Duration::from_millis(200));
    let specs = provider.specs("bot").await;
    assert_eq!(specs.len(), 1);

    let res = provider
        .call(
            ToolInvocation {
                agent: "bot".to_owned(),
                tool: qt("s1", "echo"),
                run_id: RunId::generate(),
                call_id: CallId::generate(),
                arguments: JsonObject::from_iter([("msg".to_owned(), json!("authed"))]),
                bound: JsonObject::new(),
                accept_images: false,
            },
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(res.outcome, ToolOutcome::Ok);
    assert!(res.text.contains("authed"));

    srv.stop().await;
}

// ---------------------------------------------------------------- outages

/// Accepts connections and counts them, then closes them or never answers.
async fn broken_server(hold: bool) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&attempts);
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            if hold {
                held.push(socket);
            }
        }
    });
    (url, attempts)
}

fn one_tool_provider(url: String, timeout: Duration) -> McpTools {
    McpTools::new(
        &BTreeMap::from([("s1".to_owned(), server_cfg(url, timeout))]),
        &BTreeMap::from([(
            "bot".to_owned(),
            agent_cfg(BTreeMap::from([(
                qt("s1", "echo"),
                tool_cfg(BTreeMap::new(), None),
            )])),
        )]),
        Duration::from_millis(200),
    )
}

fn echo_call() -> ToolInvocation {
    ToolInvocation {
        agent: "bot".to_owned(),
        tool: qt("s1", "echo"),
        run_id: RunId::generate(),
        call_id: CallId::generate(),
        arguments: JsonObject::new(),
        bound: JsonObject::new(),
        accept_images: false,
    }
}

#[tokio::test]
async fn unreachable_server_is_retried_with_backoff_whatever_callers_do() {
    let (url, attempts) = broken_server(false).await;
    let provider = one_tool_provider(url, Duration::from_secs(2));

    let mut calls = 0;
    let end = tokio::time::Instant::now() + Duration::from_secs(1);
    while tokio::time::Instant::now() < end {
        let result = provider.call(echo_call(), &CancellationToken::new()).await;
        assert_eq!(result.outcome, ToolOutcome::Error);
        calls += 1;
        tokio::task::yield_now().await;
    }

    // 50 + 100 + 200 + 400 ms of backoff leave room for five attempts; the
    // HTTP client may open a second connection for one that was closed on it.
    let attempts = attempts.load(Ordering::SeqCst);
    assert!(calls > 100, "callers must fail fast, got {calls} calls");
    assert!((2..=12).contains(&attempts), "{attempts} attempts");
}

#[tokio::test]
async fn callers_of_a_silent_server_share_one_connect_timeout() {
    let (url, _) = broken_server(true).await;
    let provider = one_tool_provider(url, Duration::from_millis(300));

    let started = tokio::time::Instant::now();
    let cancel = CancellationToken::new();
    let results = join_all((0..20).map(|_| provider.call(echo_call(), &cancel))).await;

    assert!(results.iter().all(|r| r.outcome == ToolOutcome::Error));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "20 callers took {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn cancel_while_connecting_returns_at_once() {
    let (url, attempts) = broken_server(true).await;
    let provider = one_tool_provider(url, Duration::from_secs(30));
    let cancel = CancellationToken::new();

    let call = provider.call(echo_call(), &cancel);
    let cancel_once_connecting = async {
        while attempts.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        cancel.cancel();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(call, cancel_once_connecting)
    })
    .await
    .expect("cancel must not wait for the connect timeout");
    assert_eq!(result.outcome, ToolOutcome::Cancelled);
}

#[tokio::test]
async fn image_validation_limits_and_vision_flag() {
    use base64::Engine as _;
    use testkit::{FakeMcp, ToolContent};
    use weftline::types::{MAX_REQUEST_IMAGES, MAX_TOOL_IMAGE_BYTES};

    let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
    let valid_png = b"\x89PNG\r\n\x1a\nfake-png-body".to_vec();
    let valid_jpeg = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10];
    let valid_webp = b"RIFF\x04\x00\x00\x00WEBPbody".to_vec();
    let mut oversized_png = b"\x89PNG\r\n\x1a\n".to_vec();
    oversized_png.resize(MAX_TOOL_IMAGE_BYTES + 1, 0xAB);

    let mcp = FakeMcp::start().await;
    let empty_schema = json!({ "type": "object", "properties": {} });

    mcp.tool("valid", empty_schema.clone())
        .blocks(vec![
            ToolContent::text("caption"),
            ToolContent::image(b64(&valid_png), "image/png"),
            ToolContent::image(b64(&valid_jpeg), "IMAGE/JPEG"),
            ToolContent::image(b64(&valid_webp), "image/webp"),
        ])
        .register();

    mcp.tool("bad", empty_schema.clone())
        .blocks(vec![
            ToolContent::image("!!!not-base64!!!", "image/png"),
            ToolContent::image(b64(&valid_jpeg), "image/png"),
            ToolContent::image(b64(b"GIF89a123456"), "image/gif"),
            ToolContent::image(b64(&oversized_png), "image/png"),
            ToolContent::image("", "image/png"),
        ])
        .register();

    let many_blocks: Vec<ToolContent> = (0..=MAX_REQUEST_IMAGES)
        .map(|i| {
            let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
            png.push(i as u8);
            ToolContent::image(b64(&png), "image/png")
        })
        .collect();
    mcp.tool("many", empty_schema)
        .blocks(many_blocks)
        .register();

    let provider = McpTools::new(
        &BTreeMap::from([(
            "s1".to_owned(),
            server_cfg(mcp.url().to_owned(), Duration::from_secs(10)),
        )]),
        &BTreeMap::from([(
            "bot".to_owned(),
            agent_cfg(BTreeMap::from([
                (qt("s1", "valid"), tool_cfg(BTreeMap::new(), None)),
                (qt("s1", "bad"), tool_cfg(BTreeMap::new(), None)),
                (qt("s1", "many"), tool_cfg(BTreeMap::new(), None)),
            ])),
        )]),
        Duration::from_secs(2),
    );

    let make_inv = |tool: &str, accept_images: bool| ToolInvocation {
        agent: "bot".to_owned(),
        tool: qt("s1", tool),
        run_id: RunId::generate(),
        call_id: CallId::generate(),
        arguments: JsonObject::new(),
        bound: JsonObject::new(),
        accept_images,
    };

    // 1. accept_images = false keeps the exact legacy marker and stores nothing.
    let res_off = provider
        .call(make_inv("valid", false), &CancellationToken::new())
        .await;
    assert_eq!(res_off.outcome, ToolOutcome::Ok);
    assert!(res_off.images.is_empty());
    assert_eq!(
        res_off.text,
        "caption\n[image image/png omitted]\n[image IMAGE/JPEG omitted]\n[image image/webp omitted]"
    );

    // 2. accept_images = true accepts PNG, JPEG (normalized lowercase), WebP.
    let res_on = provider
        .call(make_inv("valid", true), &CancellationToken::new())
        .await;
    assert_eq!(res_on.outcome, ToolOutcome::Ok);
    assert_eq!(
        res_on.text,
        "caption\n[image image/png]\n[image image/jpeg]\n[image image/webp]"
    );
    assert_eq!(res_on.images.len(), 3);
    assert_eq!(res_on.images[0].mime_type, "image/png");
    assert_eq!(res_on.images[0].data, valid_png);
    assert_eq!(res_on.images[1].mime_type, "image/jpeg");
    assert_eq!(res_on.images[1].data, valid_jpeg);
    assert_eq!(res_on.images[2].mime_type, "image/webp");
    assert_eq!(res_on.images[2].data, valid_webp);

    // 3. Malformed / unsupported / oversized / empty images never fail the call.
    let res_bad = provider
        .call(make_inv("bad", true), &CancellationToken::new())
        .await;
    assert_eq!(res_bad.outcome, ToolOutcome::Ok);
    assert!(res_bad.images.is_empty());
    let lines: Vec<&str> = res_bad.text.lines().collect();
    assert_eq!(lines.len(), 5, "got: {}", res_bad.text);
    assert!(lines[0].contains("invalid base64"), "{}", lines[0]);
    assert!(lines[1].contains("signature"), "{}", lines[1]);
    assert!(lines[2].contains("unsupported"), "{}", lines[2]);
    assert!(lines[3].contains("5 MiB"), "{}", lines[3]);
    assert!(lines[4].contains("empty"), "{}", lines[4]);

    // 4. Single result is also capped at MAX_REQUEST_IMAGES.
    let res_many = provider
        .call(make_inv("many", true), &CancellationToken::new())
        .await;
    assert_eq!(res_many.outcome, ToolOutcome::Ok);
    assert_eq!(res_many.images.len(), MAX_REQUEST_IMAGES);
    assert!(res_many.text.contains("image count limit reached"));
}
