//! Integration tests for `weftline::server` over real TCP / WebSocket sockets
//! (`tokio-tungstenite`), real `SqliteStore`, and a fake `CoreApi`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_util::sync::CancellationToken;

use testkit::wait_until;
use weftline::ports::{Accepted, ApiError, CoreApi, DeltaSender, HookCallError, PluginLink, Store};
use weftline::server::{PluginHub, ServerDeps, serve};
use weftline::settings::{
    AgentSettings, LimitSettings, ModelSettings, PluginSettings, Secret, ServerSettings, Settings,
};
use weftline::store::SqliteStore;
use weftline::types::{
    ChatReply, Context, ContextKey, ContextValue, Delta, HookCall, HookDecision, HookId, HookMode,
    HookPoint, HookReply, InputPart, MessageId, NewRun, RunId, RunStatus, RunView, SessionKey,
    WhenBusy,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(15);

// ---------------------------------------------------------------- fake CoreApi

#[derive(Default)]
struct FakeCoreState {
    started_runs: Vec<NewRun>,
    start_reply: Option<Result<Accepted, ApiError>>,
    cancel_reply: Option<Result<RunStatus, ApiError>>,
    get_reply: Option<Result<RunView, ApiError>>,
    reset_reply: Option<Result<(), ApiError>>,
    resolve_reply: Option<Result<(), ApiError>>,
    upload_reply: Option<Result<weftline::types::BlobMeta, ApiError>>,
    last_reset: Option<SessionKey>,
    last_resolve: Option<(String, HookId, HookDecision, Option<String>)>,
}

#[derive(Default)]
struct FakeCoreApi {
    state: Mutex<FakeCoreState>,
}

impl FakeCoreApi {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn set_start_reply(&self, reply: Result<Accepted, ApiError>) {
        self.state.lock().unwrap().start_reply = Some(reply);
    }

    fn set_cancel_reply(&self, reply: Result<RunStatus, ApiError>) {
        self.state.lock().unwrap().cancel_reply = Some(reply);
    }

    fn set_get_reply(&self, reply: Result<RunView, ApiError>) {
        self.state.lock().unwrap().get_reply = Some(reply);
    }

    fn set_reset_reply(&self, reply: Result<(), ApiError>) {
        self.state.lock().unwrap().reset_reply = Some(reply);
    }

    fn set_resolve_reply(&self, reply: Result<(), ApiError>) {
        self.state.lock().unwrap().resolve_reply = Some(reply);
    }

    fn set_upload_reply(&self, reply: Option<Result<weftline::types::BlobMeta, ApiError>>) {
        self.state.lock().unwrap().upload_reply = reply;
    }

    fn started_runs(&self) -> Vec<NewRun> {
        self.state.lock().unwrap().started_runs.clone()
    }

    fn last_reset(&self) -> Option<SessionKey> {
        self.state.lock().unwrap().last_reset.clone()
    }

    fn last_resolve(&self) -> Option<(String, HookId, HookDecision, Option<String>)> {
        self.state.lock().unwrap().last_resolve.clone()
    }
}

#[async_trait]
impl CoreApi for FakeCoreApi {
    async fn start_run(&self, new: NewRun) -> Result<Accepted, ApiError> {
        let mut st = self.state.lock().unwrap();
        let idx = st.started_runs.len() + 1;
        st.started_runs.push(new);
        if let Some(reply) = st.start_reply.clone() {
            return reply;
        }
        Ok(Accepted {
            run_id: RunId(format!("run_{idx}")),
            status: RunStatus::Queued,
            duplicate: false,
            steered: None,
        })
    }

    async fn cancel_run(&self, _plugin: &str, _run_id: &RunId) -> Result<RunStatus, ApiError> {
        self.state
            .lock()
            .unwrap()
            .cancel_reply
            .clone()
            .unwrap_or(Ok(RunStatus::Cancelled))
    }

    async fn get_run(&self, plugin: &str, run_id: &RunId) -> Result<RunView, ApiError> {
        if let Some(reply) = self.state.lock().unwrap().get_reply.clone() {
            return reply;
        }
        Ok(RunView {
            run_id: run_id.clone(),
            status: RunStatus::Completed,
            agent: "bot".into(),
            session: format!("{plugin}/s1"),
            text: Some("done".into()),
            error: None,
        })
    }

    async fn reset_session(&self, session: &SessionKey) -> Result<(), ApiError> {
        let mut st = self.state.lock().unwrap();
        st.last_reset = Some(session.clone());
        st.reset_reply.clone().unwrap_or(Ok(()))
    }

    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: HookDecision,
        by: Option<String>,
    ) -> Result<(), ApiError> {
        let mut st = self.state.lock().unwrap();
        st.last_resolve = Some((plugin.to_owned(), hook_id.clone(), decision, by));
        st.resolve_reply.clone().unwrap_or(Ok(()))
    }

    async fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn upload_blob(
        &self,
        _plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
    ) -> Result<weftline::types::BlobMeta, ApiError> {
        if let Some(reply) = self.state.lock().unwrap().upload_reply.clone() {
            return reply;
        }
        Ok(weftline::types::BlobMeta {
            blob_id: weftline::types::BlobId::generate(),
            mime_type: mime_type.to_owned(),
            size: data.len(),
        })
    }
}

// ---------------------------------------------------------------- harness

fn test_settings(db_path: std::path::PathBuf, max_message_bytes: usize) -> Settings {
    let mut plugins = BTreeMap::new();
    plugins.insert(
        "discord".into(),
        PluginSettings {
            token: Secret::new("tok-discord"),
            can_trigger: true,
            can_subscribe: true,
            hooks: BTreeSet::new(),
            agents: BTreeSet::from(["bot".to_owned()]),
            observe: BTreeSet::new(),
            context: BTreeSet::new(),
        },
    );
    plugins.insert(
        "observer".into(),
        PluginSettings {
            token: Secret::new("tok-observer"),
            can_trigger: false,
            can_subscribe: true,
            hooks: BTreeSet::from([HookPoint::ToolBefore]),
            agents: BTreeSet::new(),
            observe: BTreeSet::from(["bot".to_owned()]),
            context: BTreeSet::new(),
        },
    );
    plugins.insert(
        "trigger_only".into(),
        PluginSettings {
            token: Secret::new("tok-trigger"),
            can_trigger: true,
            can_subscribe: false,
            hooks: BTreeSet::new(),
            agents: BTreeSet::from(["bot".to_owned(), "secret".to_owned()]),
            observe: BTreeSet::new(),
            context: BTreeSet::new(),
        },
    );

    let mut models = BTreeMap::new();
    models.insert(
        "main".into(),
        ModelSettings {
            base_url: "http://127.0.0.1:1/v1".into(),
            api_key: None,
            model: "test-model".into(),
            echo_reasoning: false,
            vision: false,
            idle_timeout: Duration::from_secs(30),
            total_timeout: Duration::from_secs(60),
            max_retries: 0,
        },
    );

    let mut agents = BTreeMap::new();
    for name in ["bot", "secret"] {
        agents.insert(
            name.to_owned(),
            AgentSettings {
                model: "main".into(),
                prompt: "you are a bot".into(),
                max_turns: 5,
                history_runs: 10,
                max_tool_result_bytes: 65536,
                tools: BTreeMap::new(),
                hooks: Vec::new(),
            },
        );
    }

    Settings {
        server: ServerSettings {
            listen: "127.0.0.1:0".into(),
            database: db_path,
            cancel_grace: Duration::from_secs(10),
            max_suspend: Duration::from_secs(86400),
            max_message_bytes,
        },
        models,
        plugins,
        tools: BTreeMap::new(),
        agents,
        limits: LimitSettings {
            llm_concurrency: 4,
            llm_reserve: BTreeMap::new(),
            queue_max: 200,
            per_context: Vec::new(),
            tool_concurrency: BTreeMap::new(),
        },
    }
}

struct Harness {
    _dir: TempDir,
    addr: SocketAddr,
    api: Arc<FakeCoreApi>,
    store: Arc<SqliteStore>,
    hub: Arc<PluginHub>,
    deltas: DeltaSender,
    cancel: CancellationToken,
    server_task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl Harness {
    async fn start() -> Self {
        Self::start_with_max_bytes(1024 * 1024).await
    }

    async fn start_with_max_bytes(max_message_bytes: usize) -> Self {
        let dir = TempDir::new().unwrap();
        let settings = test_settings(dir.path().join("weftline.sqlite"), max_message_bytes);
        Self::start_with_settings(dir, settings).await
    }

    async fn start_with_settings(dir: TempDir, settings: Settings) -> Self {
        let store = Arc::new(SqliteStore::open(&settings.server.database).await.unwrap());
        let settings = Arc::new(settings);
        let api = FakeCoreApi::new();
        let hub = PluginHub::new();
        let (deltas, _) = broadcast::channel(1024);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();

        let deps = ServerDeps {
            settings,
            api: Arc::clone(&api) as Arc<dyn CoreApi>,
            store: Arc::clone(&store) as Arc<dyn Store>,
            hub: Arc::clone(&hub),
            deltas: deltas.clone(),
        };
        let srv_cancel = cancel.clone();
        let server_task = tokio::spawn(async move { serve(listener, deps, srv_cancel).await });

        Self {
            _dir: dir,
            addr,
            api,
            store,
            hub,
            deltas,
            cancel,
            server_task: Some(server_task),
        }
    }

    fn http_url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn ws_url(&self) -> String {
        format!("ws://{}/plugin/v1", self.addr)
    }

    async fn connect(&self, token: &str) -> WsClient {
        let mut req = self.ws_url().into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        let (ws, _) = tokio_tungstenite::connect_async(req)
            .await
            .expect("ws connect failed");
        WsClient {
            ws,
            next_id: 1,
            buffered_notifications: Vec::new(),
        }
    }

    async fn connect_initialized(&self, token: &str, hooks: &[&str]) -> (WsClient, Value) {
        let mut client = self.connect(token).await;
        let res = client
            .call(
                "initialize",
                json!({
                    "versions": [1],
                    "hooks": hooks,
                    "software": "test/0.1"
                }),
            )
            .await
            .expect("initialize failed");
        (client, res)
    }

    async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(handle) = self.server_task.take() {
            timeout(Duration::from_secs(5), handle)
                .await
                .expect("server did not shut down in time")
                .unwrap()
                .unwrap();
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct WsClient {
    ws: WsStream,
    next_id: i64,
    buffered_notifications: Vec<Value>,
}

impl WsClient {
    async fn send_raw(&mut self, msg: WsMsg) {
        self.ws.send(msg).await.unwrap();
    }

    async fn send_json(&mut self, v: &Value) {
        self.ws
            .send(WsMsg::Text(serde_json::to_string(v).unwrap().into()))
            .await
            .unwrap();
    }

    async fn send_request(&mut self, method: &str, params: Value) -> i64 {
        let id = self.next_id;
        self.next_id += 1;
        let frame = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        self.send_json(&frame).await;
        id
    }

    async fn recv_json(&mut self) -> Option<Value> {
        loop {
            match self.ws.next().await {
                Some(Ok(WsMsg::Text(t))) => {
                    return Some(serde_json::from_str(&t).expect("valid json from server"));
                }
                Some(Ok(WsMsg::Ping(p))) => {
                    let _ = self.ws.send(WsMsg::Pong(p)).await;
                }
                Some(Ok(WsMsg::Pong(_))) => continue,
                Some(Ok(WsMsg::Close(_))) | None | Some(Err(_)) => return None,
                Some(Ok(other)) => panic!("unexpected ws frame from server: {other:?}"),
            }
        }
    }

    /// Sends a request and waits for the matching response, buffering any
    /// interleaved notifications/requests from the server.
    async fn call(&mut self, method: &str, params: Value) -> Result<Value, Value> {
        let id = self.send_request(method, params).await;
        loop {
            let msg = self
                .recv_json()
                .await
                .expect("connection closed while awaiting rpc response");
            if msg.get("id").and_then(Value::as_i64) == Some(id)
                && (msg.get("result").is_some() || msg.get("error").is_some())
            {
                if let Some(res) = msg.get("result") {
                    return Ok(res.clone());
                }
                return Err(msg.get("error").unwrap().clone());
            }
            self.buffered_notifications.push(msg);
        }
    }

    /// Returns the next buffered or incoming server notification/request.
    async fn next_notification(&mut self) -> Value {
        if !self.buffered_notifications.is_empty() {
            return self.buffered_notifications.remove(0);
        }
        self.recv_json()
            .await
            .expect("connection closed while awaiting notification")
    }

    async fn expect_closed(&mut self) {
        loop {
            match self.ws.next().await {
                Some(Ok(WsMsg::Close(_))) | None | Some(Err(_)) => return,
                Some(Ok(WsMsg::Ping(p))) => {
                    let _ = self.ws.send(WsMsg::Pong(p)).await;
                }
                Some(Ok(_)) => {}
            }
        }
    }
}

fn valid_run_body(req_id: &str) -> Value {
    json!({
        "agent": "bot",
        "session": "chan-1",
        "request_id": req_id,
        "input": [{ "type": "text", "text": "hello" }],
        "context": { "user_id": "42", "count": 3, "admin": true },
        "metadata": { "msg": 99 }
    })
}

async fn write_store_run(
    store: &SqliteStore,
    plugin: &str,
    agent: &str,
    session: &str,
    req_id: &str,
    metadata: Option<Value>,
) -> RunId {
    let res = store
        .create_run(
            NewRun {
                plugin: plugin.into(),
                agent: agent.into(),
                session: Some(session.into()),
                request_id: req_id.into(),
                fingerprint: format!("fp-{req_id}"),
                input: vec![InputPart::Text { text: "hi".into() }],
                context: Context::new(),
                metadata,
                when_busy: WhenBusy::Queue,
            },
            10_000,
            &[],
            None,
        )
        .await
        .unwrap();
    match res {
        weftline::ports::CreateRun::Created(run) => run.id,
        other => panic!("expected Created, got {other:?}"),
    }
}

// ---------------------------------------------------------------- tests

#[tokio::test]
async fn healthz_and_auth_rejected_before_upgrade() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;
        let http = reqwest::Client::new();

        // GET /healthz needs no auth
        let resp = http.get(h.http_url("/healthz")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // Missing token on WS -> 401 with protocol error body, before upgrade
        let resp = http.get(h.http_url("/plugin/v1")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"]["code"], "unauthorized");

        // Wrong token on WS upgrade -> 401 with protocol error body
        let mut req = h.ws_url().into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_static("Bearer wrong-tok"),
        );
        let err = tokio_tungstenite::connect_async(req)
            .await
            .expect_err("wrong token must fail upgrade");
        match err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
                let bytes = resp.body().as_deref().unwrap_or(&[]);
                let parsed: Value = serde_json::from_slice(bytes).unwrap();
                assert_eq!(parsed["error"]["code"], "unauthorized");
            }
            other => panic!("expected HTTP 401 response, got {other:?}"),
        }

        // Wrong token on POST /v1/runs -> 401
        let resp = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("nope")
            .json(&valid_run_body("r1"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"]["code"], "unauthorized");

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn handshake_rules_and_errors() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;

        // 1. First request not `initialize` -> `invalid` and close
        let mut c = h.connect("tok-discord").await;
        let err = c.call("run.start", valid_run_body("r1")).await.unwrap_err();
        assert_eq!(err["code"], -32000);
        assert_eq!(err["data"]["code"], "invalid");
        c.expect_closed().await;

        // 2. Unsupported version -> `unsupported_version` and close
        let mut c = h.connect("tok-discord").await;
        let err = c
            .call("initialize", json!({ "versions": [2, 3] }))
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "unsupported_version");
        c.expect_closed().await;

        // 3. Hook without permission -> `forbidden` and close
        let mut c = h.connect("tok-discord").await;
        let err = c
            .call(
                "initialize",
                json!({ "versions": [1], "hooks": ["tool.before"] }),
            )
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "forbidden");
        c.expect_closed().await;

        // 4. Unauthorized hook point `model.before` -> `forbidden` and close
        let mut c = h.connect("tok-observer").await;
        let err = c
            .call(
                "initialize",
                json!({ "versions": [1], "hooks": ["model.before"] }),
            )
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "forbidden");
        c.expect_closed().await;

        // 5. Valid initialize, second initialize -> `invalid` (connection stays open)
        //    Unknown method -> `-32601`, bad params -> `-32602`
        let (mut c, init) = h.connect_initialized("tok-discord", &[]).await;
        assert_eq!(init["version"], 1);
        assert_eq!(init["plugin"], "discord");
        assert_eq!(init["agents"], json!(["bot"]));
        assert_eq!(init["permissions"], json!(["trigger", "subscribe"]));

        let err = c
            .call("initialize", json!({ "versions": [1] }))
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "invalid");

        let err = c.call("no.such.method", json!({})).await.unwrap_err();
        assert_eq!(err["code"], -32601);

        let err = c
            .call("run.get", json!({ "run_id": 123 }))
            .await
            .unwrap_err();
        assert_eq!(err["code"], -32602);
        assert!(!err["message"].as_str().unwrap().is_empty());

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn binary_frame_oversized_and_garbage_close_connection() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start_with_max_bytes(512).await;

        // 1. Binary frame closes connection
        let (mut c, _) = h.connect_initialized("tok-discord", &[]).await;
        c.send_raw(WsMsg::Binary(vec![1, 2, 3].into())).await;
        c.expect_closed().await;

        // 2. Oversized WebSocket message closes connection
        let (mut c, _) = h.connect_initialized("tok-discord", &[]).await;
        let huge = "a".repeat(2048);
        let _ = c.ws.send(WsMsg::Text(huge.into())).await;
        c.expect_closed().await;

        // 3. Oversized HTTP body rejected with 413 + protocol error body
        let http = reqwest::Client::new();
        let resp = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("tok-discord")
            .body("x".repeat(2048))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"]["code"], "invalid");

        // 4. Garbage JSON gets parse error (-32700) and closes after max_bad_messages
        let (mut c, _) = h.connect_initialized("tok-discord", &[]).await;
        for _ in 0..10 {
            let _ = c.ws.send(WsMsg::Text("not json{{{".into())).await;
        }
        let first = c.recv_json().await.unwrap();
        assert_eq!(first["error"]["code"], -32700);
        c.expect_closed().await;

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn validation_table_ws_and_http_and_fingerprint() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;
        let http = reqwest::Client::new();
        let (mut ws, _) = h.connect_initialized("tok-discord", &[]).await;

        let cases: Vec<(&str, Value, &str, StatusCode)> = vec![
            (
                "unknown agent",
                json!({"agent": "nope", "request_id": "r1", "input": [{"type": "text", "text": "hi"}]}),
                "not_found",
                StatusCode::NOT_FOUND,
            ),
            (
                "agent not in plugin.agents",
                json!({"agent": "secret", "request_id": "r2", "input": [{"type": "text", "text": "hi"}]}),
                "not_found",
                StatusCode::NOT_FOUND,
            ),
            (
                "empty request_id",
                json!({"agent": "bot", "request_id": "", "input": [{"type": "text", "text": "hi"}]}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "too long request_id",
                json!({"agent": "bot", "request_id": "a".repeat(257), "input": [{"type": "text", "text": "hi"}]}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "control char request_id",
                json!({"agent": "bot", "request_id": "a\nb", "input": [{"type": "text", "text": "hi"}]}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "empty session",
                json!({"agent": "bot", "session": "", "request_id": "r3", "input": [{"type": "text", "text": "hi"}]}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "control char session",
                json!({"agent": "bot", "session": "s\x001", "request_id": "r4", "input": [{"type": "text", "text": "hi"}]}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "empty input",
                json!({"agent": "bot", "request_id": "r5", "input": []}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "blank input",
                json!({"agent": "bot", "request_id": "r6", "input": [{"type": "text", "text": "   \t\n"}]}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "unsupported input type",
                json!({"agent": "bot", "request_id": "r7", "input": [{"type": "audio", "url": "http://x"}]}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "empty image blob_id",
                json!({"agent": "bot", "request_id": "r7b", "input": [{"type": "image", "blob_id": ""}]}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "more than 10 image parts",
                json!({"agent": "bot", "request_id": "r7c", "input": (0..11).map(|i| json!({"type": "image", "blob_id": format!("blob_{i}")})).collect::<Vec<_>>()}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "invalid context key dot",
                json!({"agent": "bot", "request_id": "r8", "input": [{"type": "text", "text": "hi"}], "context": {"a.b": "1"}}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "invalid context key too long",
                json!({"agent": "bot", "request_id": "r9", "input": [{"type": "text", "text": "hi"}], "context": {"a".repeat(65): "1"}}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "invalid context float",
                json!({"agent": "bot", "request_id": "r10", "input": [{"type": "text", "text": "hi"}], "context": {"k": 1.5}}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "invalid context null",
                json!({"agent": "bot", "request_id": "r11", "input": [{"type": "text", "text": "hi"}], "context": {"k": null}}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "invalid context nested",
                json!({"agent": "bot", "request_id": "r12", "input": [{"type": "text", "text": "hi"}], "context": {"k": {"nested": 1}}}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
            (
                "invalid when_busy value",
                json!({"agent": "bot", "request_id": "r13", "input": [{"type": "text", "text": "hi"}], "when_busy": "drop"}),
                "invalid",
                StatusCode::BAD_REQUEST,
            ),
        ];

        for (label, body, expected_code, expected_status) in cases {
            let ws_err = ws.call("run.start", body.clone()).await.unwrap_err();
            assert_eq!(ws_err["data"]["code"], expected_code, "ws case: {label}");
            if label.contains("reserved") {
                assert!(
                    ws_err["message"]
                        .as_str()
                        .unwrap()
                        .to_lowercase()
                        .contains("reserved"),
                    "ws reserved message for {label}: {ws_err}"
                );
            }

            let resp = http
                .post(h.http_url("/v1/runs"))
                .bearer_auth("tok-discord")
                .json(&body)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), expected_status, "http case: {label}");
            let hbody: Value = resp.json().await.unwrap();
            assert_eq!(hbody["error"]["code"], expected_code, "http case: {label}");
        }

        // Valid request via WS and via HTTP with different key order -> identical fingerprint,
        // namespaced context, unknown fields ignored, default when_busy = Queue.
        let ws_body = json!({
            "agent": "bot",
            "request_id": "fp-1",
            "input": [{"type": "text", "text": "hello"}],
            "context": {"user_id": "7", "level": 2, "vip": true},
            "future_field": "ignored"
        });
        let http_body_str = r#"{"future_field":"ignored","context":{"vip":true,"user_id":"7","level":2},"input":[{"text":"hello","type":"text"}],"request_id":"fp-2","agent":"bot"}"#;

        let _ = ws.call("run.start", ws_body).await.unwrap();
        let resp = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("tok-discord")
            .header("Content-Type", "application/json")
            .body(http_body_str)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        // Explicit default `when_busy: "queue"` has a DIFFERENT fingerprint from omitting it.
        let explicit_default = json!({
            "agent": "bot",
            "request_id": "fp-3",
            "input": [{"type": "text", "text": "hello"}],
            "context": {"user_id": "7", "level": 2, "vip": true},
            "future_field": "ignored",
            "when_busy": "queue"
        });
        let _ = ws.call("run.start", explicit_default).await.unwrap();

        let runs = h.api.started_runs();
        assert_eq!(runs.len(), 3);
        assert_eq!(runs[0].fingerprint, runs[1].fingerprint);
        assert_ne!(runs[0].fingerprint, runs[2].fingerprint);
        assert_eq!(runs[0].when_busy, WhenBusy::Queue);
        assert_eq!(
            runs[0].context.get(&ContextKey::new("discord", "user_id")),
            Some(&ContextValue::Text("7".into()))
        );
        assert_eq!(
            runs[0].context.get(&ContextKey::new("discord", "level")),
            Some(&ContextValue::Int(2))
        );
        assert_eq!(
            runs[0].context.get(&ContextKey::new("discord", "vip")),
            Some(&ContextValue::Bool(true))
        );

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn permissions_methods_and_all_error_codes() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;
        let http = reqwest::Client::new();

        // `observer` lacks `trigger`, has `subscribe` and `hook:tool.before`
        let (mut obs, _) = h.connect_initialized("tok-observer", &[]).await;
        for (method, params) in [
            ("run.start", valid_run_body("r1")),
            ("run.cancel", json!({"run_id": "run_1"})),
            ("run.get", json!({"run_id": "run_1"})),
            ("session.reset", json!({"session": "s1"})),
        ] {
            let err = obs.call(method, params).await.unwrap_err();
            assert_eq!(err["data"]["code"], "forbidden", "method {method}");
        }
        let resp = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("tok-observer")
            .json(&valid_run_body("r1"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            resp.json::<Value>().await.unwrap()["error"]["code"],
            "forbidden"
        );

        // `trigger_only` lacks `subscribe` and hook permissions
        let (mut trig, _) = h.connect_initialized("tok-trigger", &[]).await;
        for (method, params) in [
            ("events.subscribe", json!({"name": "s"})),
            ("events.ack", json!({"name": "s", "cursor": 1})),
            ("events.unsubscribe", json!({"name": "s"})),
            (
                "hook.resolve",
                json!({"hook_id": "h1", "action": "continue"}),
            ),
        ] {
            let err = trig.call(method, params).await.unwrap_err();
            assert_eq!(err["data"]["code"], "forbidden", "method {method}");
        }

        // `hook.resolve` accepts `continue` and `block` only
        obs.call(
            "hook.resolve",
            json!({"hook_id": "hook_1", "action": "continue", "by": "admin"}),
        )
        .await
        .unwrap();
        assert_eq!(
            h.api.last_resolve(),
            Some((
                "observer".into(),
                HookId("hook_1".into()),
                HookDecision::Continue,
                Some("admin".into())
            ))
        );
        obs.call(
            "hook.resolve",
            json!({"hook_id": "hook_2", "action": "block", "reason": "no"}),
        )
        .await
        .unwrap();
        assert_eq!(
            h.api.last_resolve(),
            Some((
                "observer".into(),
                HookId("hook_2".into()),
                HookDecision::Block {
                    reason: "no".into()
                },
                None
            ))
        );
        for bad_action in ["modify", "suspend", "other"] {
            let err = obs
                .call(
                    "hook.resolve",
                    json!({"hook_id": "hook_3", "action": bad_action}),
                )
                .await
                .unwrap_err();
            assert_eq!(err["data"]["code"], "invalid", "action {bad_action}");
        }

        // `session.reset` sets SessionKey.plugin to caller
        trig.call("session.reset", json!({"session": "room-1"}))
            .await
            .unwrap();
        assert_eq!(
            h.api.last_reset(),
            Some(SessionKey {
                plugin: "trigger_only".into(),
                name: "room-1".into(),
            })
        );

        // `run.cancel` and `run.get`
        h.api.set_cancel_reply(Ok(RunStatus::Cancelling));
        let res = trig
            .call("run.cancel", json!({"run_id": "run_9"}))
            .await
            .unwrap();
        assert_eq!(res["status"], "cancelling");

        let view = trig
            .call("run.get", json!({"run_id": "run_9"}))
            .await
            .unwrap();
        assert_eq!(view["run_id"], "run_9");
        assert_eq!(view["status"], "completed");

        // Every ApiError -> WS protocol code + HTTP status code
        let api_errors = [
            (ApiError::NotFound, "not_found", StatusCode::NOT_FOUND),
            (ApiError::Conflict, "conflict", StatusCode::CONFLICT),
            (ApiError::Busy, "busy", StatusCode::CONFLICT),
            (
                ApiError::Overloaded,
                "overloaded",
                StatusCode::TOO_MANY_REQUESTS,
            ),
            (
                ApiError::Internal,
                "internal",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];
        for (err, code, status) in api_errors {
            h.api.set_start_reply(Err(err));
            let ws_err = trig
                .call("run.start", valid_run_body("err-case"))
                .await
                .unwrap_err();
            assert_eq!(ws_err["data"]["code"], code);

            let resp = http
                .post(h.http_url("/v1/runs"))
                .bearer_auth("tok-trigger")
                .json(&valid_run_body("err-case"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), status);
            assert_eq!(resp.json::<Value>().await.unwrap()["error"]["code"], code);
        }

        // Duplicate run returns HTTP 200
        h.api.set_start_reply(Ok(Accepted {
            run_id: RunId("run_dup".into()),
            status: RunStatus::Queued,
            duplicate: true,
            steered: None,
        }));
        let resp = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("tok-trigger")
            .json(&valid_run_body("dup-1"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["duplicate"], true);

        // `already_resolved` on hook.resolve
        h.api.set_resolve_reply(Err(ApiError::AlreadyResolved));
        let err = obs
            .call(
                "hook.resolve",
                json!({"hook_id": "hook_1", "action": "continue"}),
            )
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "already_resolved");

        // `reset_session` busy / not_found
        h.api.set_reset_reply(Err(ApiError::Busy));
        let err = trig
            .call("session.reset", json!({"session": "s1"}))
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "busy");

        // `get_run` not_found
        h.api.set_get_reply(Err(ApiError::NotFound));
        let err = trig
            .call("run.get", json!({"run_id": "missing"}))
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "not_found");

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pipelined_run_starts_preserve_order() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;
        let (mut c, _) = h.connect_initialized("tok-discord", &[]).await;

        let n = 20;
        for i in 0..n {
            c.send_request("run.start", valid_run_body(&format!("req-{i:02}")))
                .await;
        }
        for _ in 0..n {
            let msg = c.recv_json().await.unwrap();
            assert!(msg.get("result").is_some(), "expected result, got {msg}");
        }

        let got: Vec<String> = h
            .api
            .started_runs()
            .into_iter()
            .map(|r| r.request_id)
            .collect();
        let expected: Vec<String> = (0..n).map(|i| format!("req-{i:02}")).collect();
        assert_eq!(got, expected);

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscription_ack_reconnect_and_offline_events() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;

        // Write 4 runs before subscribing
        for i in 0..4 {
            write_store_run(
                &h.store,
                "discord",
                "bot",
                "s1",
                &format!("r-{i}"),
                Some(json!({"idx": i})),
            )
            .await;
        }

        let (mut c1, _) = h.connect_initialized("tok-discord", &[]).await;
        c1.call(
            "events.subscribe",
            json!({
                "name": "main",
                "from": "earliest",
                "filter": { "origin": "self", "types": ["run.queued"] }
            }),
        )
        .await
        .unwrap();

        let mut cursors = Vec::new();
        for i in 0..4 {
            let ev = c1.next_notification().await;
            assert_eq!(ev["method"], "event");
            assert_eq!(ev["params"]["subscription"], "main");
            assert_eq!(ev["params"]["type"], "run.queued");
            assert_eq!(ev["params"]["metadata"]["idx"], i);
            cursors.push(ev["params"]["cursor"].as_i64().unwrap());
        }

        // Acking beyond last sent -> `invalid`
        let err = c1
            .call(
                "events.ack",
                json!({"name": "main", "cursor": cursors[3] + 1}),
            )
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "invalid");

        // Acking unknown subscription -> `not_found`
        let err = c1
            .call("events.ack", json!({"name": "nope", "cursor": 1}))
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "not_found");

        // Ack the first half (cursor[1]), then older ack (cursor[0]) is ignored
        c1.call("events.ack", json!({"name": "main", "cursor": cursors[1]}))
            .await
            .unwrap();
        c1.call("events.ack", json!({"name": "main", "cursor": cursors[0]}))
            .await
            .unwrap();

        // Disconnect
        drop(c1);

        // Write 2 more events while disconnected
        for i in 4..6 {
            write_store_run(
                &h.store,
                "discord",
                "bot",
                "s1",
                &format!("r-{i}"),
                Some(json!({"idx": i})),
            )
            .await;
        }

        // Reconnect and re-subscribe with equivalent filter (different key order / duplicate type)
        let (mut c2, _) = h.connect_initialized("tok-discord", &[]).await;
        c2.call(
            "events.subscribe",
            json!({
                "name": "main",
                "filter": { "types": ["run.queued", "run.queued"] }
            }),
        )
        .await
        .unwrap();

        // Must receive exactly indices 2, 3, 4, 5
        for expected_idx in 2..6 {
            let ev = c2.next_notification().await;
            assert_eq!(ev["method"], "event");
            assert_eq!(ev["params"]["metadata"]["idx"], expected_idx);
        }

        // Different filter on same name -> `conflict`
        let err = c2
            .call(
                "events.subscribe",
                json!({
                    "name": "main",
                    "filter": { "origin": "self", "types": ["run.*"] }
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "conflict");

        // Unsubscribe deletes it so a new filter succeeds
        c2.call("events.unsubscribe", json!({"name": "main"}))
            .await
            .unwrap();
        c2.call(
            "events.subscribe",
            json!({
                "name": "main",
                "filter": { "origin": "self", "types": ["run.*"] }
            }),
        )
        .await
        .unwrap();

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscription_visibility_observe_metadata_and_narrow_filter() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;

        // `trigger_only` writes events on `bot` (observed by `observer`) and `secret` (not observed)
        write_store_run(
            &h.store,
            "trigger_only",
            "bot",
            "s1",
            "t-bot",
            Some(json!({"secret_meta": "hidden"})),
        )
        .await;
        write_store_run(
            &h.store,
            "trigger_only",
            "secret",
            "s2",
            "t-secret",
            Some(json!({"secret_meta": "hidden"})),
        )
        .await;

        // `discord` has NO `observe`, so even with `origin: "any"` it sees nothing from `trigger_only`
        let (mut disc, _) = h.connect_initialized("tok-discord", &[]).await;
        disc.call(
            "events.subscribe",
            json!({
                "name": "all",
                "from": "earliest",
                "filter": { "origin": "any", "agents": ["bot", "secret"] }
            }),
        )
        .await
        .unwrap();
        // Write one of discord's own runs so we have a sentinel
        write_store_run(
            &h.store,
            "discord",
            "bot",
            "s3",
            "d-bot",
            Some(json!({"mine": true})),
        )
        .await;
        let ev = disc.next_notification().await;
        assert_eq!(ev["params"]["session"], "discord/s3");
        assert_eq!(ev["params"]["metadata"]["mine"], true);

        // `observer` has `observe: ["bot"]`: with `origin: "any"` it sees `bot` runs from both
        // `trigger_only` and `discord`, WITHOUT `metadata`, and NEVER sees `secret`!
        let (mut obs, _) = h.connect_initialized("tok-observer", &[]).await;
        obs.call(
            "events.subscribe",
            json!({
                "name": "watch",
                "from": "earliest",
                "filter": {
                    "origin": "any",
                    "types": ["run.queued", "future.unknown_event"]
                }
            }),
        )
        .await
        .unwrap();

        let ev1 = obs.next_notification().await;
        let ev2 = obs.next_notification().await;
        assert_eq!(ev1["params"]["agent"], "bot");
        assert!(ev1["params"].get("metadata").is_none());
        assert_eq!(ev2["params"]["agent"], "bot");
        assert!(ev2["params"].get("metadata").is_none());

        // Narrow filter over a long log: write 500 `run.queued` events, then 2 `run.started` events
        let mut last_runs = Vec::new();
        for i in 0..500 {
            let id = write_store_run(
                &h.store,
                "discord",
                "bot",
                &format!("bulk-{i}"),
                &format!("bulk-{i}"),
                None,
            )
            .await;
            if i >= 498 {
                last_runs.push(id);
            }
        }
        for id in &last_runs {
            h.store.begin_run(id).await.unwrap();
        }

        let (mut narrow, _) = h.connect_initialized("tok-discord", &[]).await;
        narrow
            .call(
                "events.subscribe",
                json!({
                    "name": "only-started",
                    "from": "earliest",
                    "filter": { "origin": "self", "types": ["run.started"] }
                }),
            )
            .await
            .unwrap();
        let s1 = narrow.next_notification().await;
        let s2 = narrow.next_notification().await;
        assert_eq!(s1["params"]["type"], "run.started");
        assert_eq!(s2["params"]["type"], "run.started");
        assert_eq!(s1["params"]["run_id"], last_runs[0].as_str());
        assert_eq!(s2["params"]["run_id"], last_runs[1].as_str());

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscription_and_hook_takeover() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;

        // --- Subscription takeover ---
        let (mut c1, _) = h.connect_initialized("tok-discord", &[]).await;
        c1.call(
            "events.subscribe",
            json!({"name": "feed", "from": "earliest"}),
        )
        .await
        .unwrap();

        let (mut c2, _) = h.connect_initialized("tok-discord", &[]).await;
        c2.call(
            "events.subscribe",
            json!({"name": "feed", "from": "earliest"}),
        )
        .await
        .unwrap();

        // c1 gets `superseded { "subscription": "feed" }`
        let sup = c1.next_notification().await;
        assert_eq!(sup["method"], "superseded");
        assert_eq!(sup["params"], json!({"subscription": "feed"}));

        // New event goes to c2; c1's ack is now `not_found`
        write_store_run(&h.store, "discord", "bot", "s1", "after-takeover", None).await;
        let ev = c2.next_notification().await;
        assert_eq!(ev["method"], "event");
        let cursor = ev["params"]["cursor"].as_i64().unwrap();

        let err = c1
            .call("events.ack", json!({"name": "feed", "cursor": cursor}))
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "not_found");

        // Re-subscribing on the SAME connection restarts from acked without `superseded`
        c2.call("events.subscribe", json!({"name": "feed"}))
            .await
            .unwrap();
        let replay = c2.next_notification().await;
        assert_eq!(replay["method"], "event");
        assert_eq!(replay["params"]["cursor"], cursor);

        // --- Hook takeover ---
        let (mut h1, _) = h
            .connect_initialized("tok-observer", &["tool.before"])
            .await;
        let (mut h2, _) = h
            .connect_initialized("tok-observer", &["tool.before"])
            .await;

        let sup = h1.next_notification().await;
        assert_eq!(sup["method"], "superseded");
        assert_eq!(sup["params"], json!({"hook": "tool.before"}));

        // New hook call goes to h2
        let call = HookCall {
            hook_id: HookId("hook_takeover".into()),
            point: HookPoint::ToolBefore,
            mode: HookMode::Gate,
            agent: "bot".into(),
            run_id: RunId("run_1".into()),
            session: "discord/s1".into(),
            context: Context::new(),
            timeout_ms: 5000,
            data: json!({"tool": "t", "arguments": {}, "bound": {}}),
        };
        let hub = Arc::clone(&h.hub);
        let task = tokio::spawn(async move {
            hub.call_hook("observer", call, Duration::from_secs(5))
                .await
        });

        let req = h2.next_notification().await;
        assert_eq!(req["method"], "hook.call");
        assert_eq!(req["params"]["hook_id"], "hook_takeover");
        h2.send_json(&json!({
            "jsonrpc": "2.0",
            "id": req["id"],
            "result": { "action": "continue" }
        }))
        .await;

        let reply = task.await.unwrap().unwrap();
        assert_eq!(reply, HookReply::Continue);

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn hook_offline_disconnect_retry_superseded_and_errors() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;

        let make_call = |id: &str| HookCall {
            hook_id: HookId(id.into()),
            point: HookPoint::ToolBefore,
            mode: HookMode::Gate,
            agent: "bot".into(),
            run_id: RunId("run_1".into()),
            session: "discord/s1".into(),
            context: Context::new(),
            timeout_ms: 5000,
            data: json!({"tool": "t", "arguments": {}, "bound": {}}),
        };

        // 1. Offline then connects -> receives hook.call and answers
        let hub = Arc::clone(&h.hub);
        let call1 = make_call("hook_offline");
        let task = tokio::spawn(async move {
            hub.call_hook("observer", call1, Duration::from_secs(5))
                .await
        });
        tokio::task::yield_now().await;

        let (mut c1, _) = h
            .connect_initialized("tok-observer", &["tool.before"])
            .await;
        let req = c1.next_notification().await;
        assert_eq!(req["method"], "hook.call");
        assert_eq!(req["params"]["hook_id"], "hook_offline");
        c1.send_json(&json!({
            "jsonrpc": "2.0",
            "id": req["id"],
            "result": { "action": "block", "reason": "nope" }
        }))
        .await;
        assert_eq!(
            task.await.unwrap().unwrap(),
            HookReply::Block {
                reason: "nope".into()
            }
        );

        // 2. Connection lost during a hook -> reconnects and receives same hook_id
        let hub = Arc::clone(&h.hub);
        let call2 = make_call("hook_retry");
        let task = tokio::spawn(async move {
            hub.call_hook("observer", call2, Duration::from_secs(5))
                .await
        });
        let req = c1.next_notification().await;
        assert_eq!(req["params"]["hook_id"], "hook_retry");
        // Drop c1 without answering
        drop(c1);

        let (mut c2, _) = h
            .connect_initialized("tok-observer", &["tool.before"])
            .await;
        let req2 = c2.next_notification().await;
        assert_eq!(req2["method"], "hook.call");
        assert_eq!(req2["params"]["hook_id"], "hook_retry");
        c2.send_json(&json!({
            "jsonrpc": "2.0",
            "id": req2["id"],
            "result": { "action": "continue" }
        }))
        .await;
        assert_eq!(task.await.unwrap().unwrap(), HookReply::Continue);

        // 3. Superseded connection may still answer an in-flight call
        let hub = Arc::clone(&h.hub);
        let call3 = make_call("hook_superseded_ok");
        let task = tokio::spawn(async move {
            hub.call_hook("observer", call3, Duration::from_secs(5))
                .await
        });
        let req3 = c2.next_notification().await;
        assert_eq!(req3["params"]["hook_id"], "hook_superseded_ok");

        // c3 supersedes c2
        let (mut c3, _) = h
            .connect_initialized("tok-observer", &["tool.before"])
            .await;
        let sup = c2.next_notification().await;
        assert_eq!(sup["method"], "superseded");

        // c2 still answers req3
        c2.send_json(&json!({
            "jsonrpc": "2.0",
            "id": req3["id"],
            "result": { "action": "continue" }
        }))
        .await;
        assert_eq!(task.await.unwrap().unwrap(), HookReply::Continue);

        // 4. Invalid reply & RPC error -> HookCallError::Invalid
        let hub = Arc::clone(&h.hub);
        let call4 = make_call("hook_bad_reply");
        let task = tokio::spawn(async move {
            hub.call_hook("observer", call4, Duration::from_secs(5))
                .await
        });
        let req4 = c3.next_notification().await;
        c3.send_json(&json!({
            "jsonrpc": "2.0",
            "id": req4["id"],
            "result": { "action": "unknown_action" }
        }))
        .await;
        assert!(matches!(
            task.await.unwrap(),
            Err(HookCallError::Invalid(_))
        ));

        let hub = Arc::clone(&h.hub);
        let call5 = make_call("hook_rpc_err");
        let task = tokio::spawn(async move {
            hub.call_hook("observer", call5, Duration::from_secs(5))
                .await
        });
        let req5 = c3.next_notification().await;
        c3.send_json(&json!({
            "jsonrpc": "2.0",
            "id": req5["id"],
            "error": { "code": -32000, "message": "boom" }
        }))
        .await;
        assert!(matches!(
            task.await.unwrap(),
            Err(HookCallError::Invalid(_))
        ));

        // 5. Timeout when plugin doesn't answer
        let res = h
            .hub
            .call_hook(
                "observer",
                make_call("hook_timeout"),
                Duration::from_millis(80),
            )
            .await;
        assert_eq!(res, Err(HookCallError::Timeout));

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn slow_client_does_not_affect_healthy_client_over_5000_events() {
    timeout(Duration::from_secs(120), async {
        let h = Harness::start().await;

        // Slow client subscribes and then NEVER reads another frame
        let (mut slow, _) = h.connect_initialized("tok-discord", &[]).await;
        slow.call(
            "events.subscribe",
            json!({"name": "slow-sub", "from": "earliest"}),
        )
        .await
        .unwrap();

        // Healthy client subscribes
        let (mut fast, _) = h.connect_initialized("tok-observer", &[]).await;
        fast.call(
            "events.subscribe",
            json!({
                "name": "fast-sub",
                "from": "earliest",
                "filter": { "origin": "any", "types": ["run.queued"] }
            }),
        )
        .await
        .unwrap();

        // Write 5000 events
        let store = Arc::clone(&h.store);
        let writer = tokio::spawn(async move {
            for i in 0..5000 {
                write_store_run(
                    &store,
                    "discord",
                    "bot",
                    &format!("s-{i}"),
                    &format!("bulk5k-{i}"),
                    None,
                )
                .await;
            }
        });

        let mut received = 0usize;
        let mut last_cursor = 0i64;
        while received < 5000 {
            let ev = fast.next_notification().await;
            assert_eq!(ev["method"], "event");
            let c = ev["params"]["cursor"].as_i64().unwrap();
            assert!(c > last_cursor);
            last_cursor = c;
            received += 1;
        }
        writer.await.unwrap();
        assert_eq!(received, 5000);

        drop(slow);
        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn deltas_never_arrive_after_message_completed_under_load_50_rounds() {
    timeout(Duration::from_secs(120), async {
        let h = Harness::start().await;

        let (mut c, _) = h.connect_initialized("tok-discord", &[]).await;
        c.call(
            "events.subscribe",
            json!({
                "name": "stream",
                "from": "now",
                "filter": { "origin": "self", "types": ["message.*"] }
            }),
        )
        .await
        .unwrap();

        // Create a single run and begin it so we can record 50 turns of replies
        let run_id = write_store_run(
            &h.store,
            "discord",
            "bot",
            "stream-s1",
            "stream-req-1",
            Some(json!({"tag": "m"})),
        )
        .await;
        h.store.begin_run(&run_id).await.unwrap();

        let store = Arc::clone(&h.store);
        let deltas = h.deltas.clone();
        let run_id_clone = run_id.clone();

        // Wait until the subscription is live (caught up) by sending a probe delta?
        // Actually `from: "now"` starts at current max cursor, and `begin_run` bumped cursor,
        // so the pump will catch up as soon as it scans `begin_run`. Let's emit 50 rounds!
        let producer = tokio::spawn(async move {
            for round in 1..=50u32 {
                let msg_id = MessageId(format!("msg_round_{round}"));
                for chunk in 0..8u32 {
                    let _ = deltas.send(Arc::new(Delta {
                        agent: "bot".into(),
                        session: SessionKey {
                            plugin: "discord".into(),
                            name: "stream-s1".into(),
                        },
                        run_id: run_id_clone.clone(),
                        message_id: msg_id.clone(),
                        turn: round,
                        text: format!("c{chunk}-"),
                    }));
                }
                let reply = ChatReply {
                    text: Some(format!("full text for round {round}")),
                    reasoning: None,
                    calls: Vec::new(),
                    usage: None,
                };
                store
                    .record_reply(&run_id_clone, round, &msg_id, &reply)
                    .await
                    .unwrap();
            }
        });

        let mut completed_seen: HashSet<String> = HashSet::new();
        let mut delta_counts: HashMap<String, usize> = HashMap::new();

        while completed_seen.len() < 50 {
            let ev = c.next_notification().await;
            assert_eq!(ev["method"], "event");
            let params = &ev["params"];
            let kind = params["type"].as_str().unwrap();
            let mid = params["data"]["message_id"].as_str().unwrap().to_owned();

            match kind {
                "message.delta" => {
                    assert!(
                        params.get("cursor").is_none(),
                        "message.delta must have no cursor"
                    );
                    assert!(
                        params.get("metadata").is_none(),
                        "message.delta must have no metadata"
                    );
                    assert!(
                        !completed_seen.contains(&mid),
                        "delta arrived AFTER message.completed for {mid}!"
                    );
                    *delta_counts.entry(mid).or_default() += 1;
                }
                "message.completed" => {
                    assert!(params.get("cursor").is_some());
                    assert_eq!(params["metadata"]["tag"], "m");
                    completed_seen.insert(mid);
                }
                other => panic!("unexpected event type: {other}"),
            }
        }

        producer.await.unwrap();
        assert_eq!(completed_seen.len(), 50);

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shutdown_closes_open_connections_with_close_frame() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;
        let (mut c1, _) = h.connect_initialized("tok-discord", &[]).await;
        let (mut c2, _) = h
            .connect_initialized("tok-observer", &["tool.before"])
            .await;

        h.cancel.cancel();

        // Both clients receive a WebSocket Close frame (code 1001)
        for client in [&mut c1, &mut c2] {
            let mut got_close = false;
            while let Some(frame) = client.ws.next().await {
                if let Ok(WsMsg::Close(Some(cf))) = frame {
                    assert_eq!(u16::from(cf.code), 1001);
                    got_close = true;
                    break;
                }
            }
            assert!(got_close, "expected close frame 1001 on shutdown");
        }

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn request_without_a_valid_token_is_refused_before_its_body() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let h = Harness::start().await;
    let mut socket = tokio::net::TcpStream::connect(h.addr).await.unwrap();
    socket
        .write_all(
            b"POST /v1/runs HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer wrong\r\n\
              Content-Length: 100\r\n\r\n{",
        )
        .await
        .unwrap();
    let mut head = [0u8; 12];
    timeout(Duration::from_secs(5), socket.read_exact(&mut head))
        .await
        .expect("core waited for the body")
        .unwrap();
    assert_eq!(&head, b"HTTP/1.1 401");
    h.shutdown().await;
}

#[tokio::test]
async fn half_sent_http_request_does_not_block_shutdown() {
    use tokio::io::AsyncWriteExt;

    let mut h = Harness::start().await;
    let mut socket = tokio::net::TcpStream::connect(h.addr).await.unwrap();
    socket
        .write_all(
            b"POST /v1/runs HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer tok-discord\r\n\
              Content-Length: 100\r\n\r\n{",
        )
        .await
        .unwrap();
    // Let the server read the head before it is told to stop.
    assert_eq!(
        reqwest::get(h.http_url("/healthz")).await.unwrap().status(),
        StatusCode::OK
    );

    h.cancel.cancel();
    timeout(Duration::from_secs(8), h.server_task.take().unwrap())
        .await
        .expect("a half-sent request blocked shutdown")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn subscription_that_cannot_read_closes_the_connection() {
    use sqlx::ConnectOptions;

    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;
        write_store_run(&h.store, "discord", "bot", "s1", "r1", None).await;
        let mut other = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(h._dir.path().join("weftline.sqlite"))
            .connect()
            .await
            .unwrap();

        let (mut client, _) = h.connect_initialized("tok-discord", &[]).await;
        sqlx::query("ALTER TABLE events RENAME TO events_gone")
            .execute(&mut other)
            .await
            .unwrap();
        client
            .send_request(
                "events.subscribe",
                json!({"name": "main", "from": "earliest"}),
            )
            .await;
        client.expect_closed().await;

        // Nothing was lost: after reconnecting the event arrives.
        sqlx::query("ALTER TABLE events_gone RENAME TO events")
            .execute(&mut other)
            .await
            .unwrap();
        let (mut client, _) = h.connect_initialized("tok-discord", &[]).await;
        client
            .call(
                "events.subscribe",
                json!({"name": "main", "from": "earliest"}),
            )
            .await
            .unwrap();
        let event = client.next_notification().await;
        assert_eq!(event["params"]["type"], "run.queued");
        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn initialize_timeout_and_idle_timeout_with_paused_time() {
    let h = Harness::start().await;
    tokio::time::pause();

    // Virtual-time budget is larger than the 90 s + 30 s + 10 s we advance below.
    timeout(Duration::from_secs(300), async {
        // 1. Connect without sending `initialize`; advance past 10 s -> server closes connection.
        let mut uninit = h.connect("tok-discord").await;
        tokio::time::advance(Duration::from_secs(11)).await;
        uninit.expect_closed().await;

        // 2. Connect, initialize, advance past 30 s -> server sends a Ping frame.
        let (mut pinged, _) = h.connect_initialized("tok-discord", &[]).await;
        tokio::time::advance(Duration::from_secs(31)).await;
        let frame = pinged
            .ws
            .next()
            .await
            .expect("expected ping frame")
            .expect("ws ok");
        assert!(
            matches!(frame, WsMsg::Ping(_)),
            "expected Ping, got {frame:?}"
        );
        drop(pinged);

        // 3. Connect, initialize, then do NOT read/reply for > 90 s (note: tungstenite
        //    auto-replies Pong when `ws.next()` reads a Ping, so we advance past 90 s first).
        let (mut silent, _) = h.connect_initialized("tok-discord", &[]).await;
        tokio::time::advance(Duration::from_secs(91)).await;
        silent.expect_closed().await;

        // Ensure `wait_until` is exercised and server shuts down cleanly.
        let cancel_clone = h.cancel.clone();
        cancel_clone.cancel();
        wait_until(Duration::from_secs(5), "cancel observed", || async {
            cancel_clone.is_cancelled().then_some(())
        })
        .await;
        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn drop_call_hook_cleans_up_and_delta_visibility_rules() {
    timeout(TEST_TIMEOUT, async {
        let h = Harness::start().await;

        // 1. Dropping a `call_hook` future cleans up cleanly.
        let (mut hook_conn, _) = h
            .connect_initialized("tok-observer", &["tool.before"])
            .await;
        let call = HookCall {
            hook_id: HookId("hook_dropped".into()),
            point: HookPoint::ToolBefore,
            mode: HookMode::Gate,
            agent: "bot".into(),
            run_id: RunId("run_1".into()),
            session: "discord/s1".into(),
            context: Context::new(),
            timeout_ms: 5000,
            data: json!({"tool": "t", "arguments": {}, "bound": {}}),
        };
        let hub = Arc::clone(&h.hub);
        let dropped_task = tokio::spawn(async move {
            hub.call_hook("observer", call, Duration::from_secs(5))
                .await
        });
        let req = hook_conn.next_notification().await;
        assert_eq!(req["params"]["hook_id"], "hook_dropped");
        dropped_task.abort();
        let _ = dropped_task.await;

        // Late reply to the dropped call is ignored, and a subsequent call succeeds.
        hook_conn
            .send_json(&json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": { "action": "continue" }
            }))
            .await;

        let call2 = HookCall {
            hook_id: HookId("hook_after_drop".into()),
            point: HookPoint::ToolBefore,
            mode: HookMode::Gate,
            agent: "bot".into(),
            run_id: RunId("run_1".into()),
            session: "discord/s1".into(),
            context: Context::new(),
            timeout_ms: 5000,
            data: json!({"tool": "t", "arguments": {}, "bound": {}}),
        };
        let hub = Arc::clone(&h.hub);
        let ok_task = tokio::spawn(async move {
            hub.call_hook("observer", call2, Duration::from_secs(5))
                .await
        });
        let req2 = hook_conn.next_notification().await;
        assert_eq!(req2["params"]["hook_id"], "hook_after_drop");
        hook_conn
            .send_json(&json!({
                "jsonrpc": "2.0",
                "id": req2["id"],
                "result": { "action": "continue" }
            }))
            .await;
        assert_eq!(ok_task.await.unwrap().unwrap(), HookReply::Continue);

        // 2. Delta visibility: `observer` observes `bot` (not `secret`) when `origin: "any"`.
        hook_conn
            .call(
                "events.subscribe",
                json!({
                    "name": "obs-deltas",
                    "from": "now",
                    "filter": { "origin": "any", "types": ["message.delta"] }
                }),
            )
            .await
            .unwrap();

        // Wait until the pump has subscribed to the delta broadcast channel.
        let deltas = h.deltas.clone();
        wait_until(Duration::from_secs(2), "delta subscriber attached", || {
            let d = deltas.clone();
            async move { (d.receiver_count() > 0).then_some(()) }
        })
        .await;

        // Delta for unobserved agent `secret` must NOT arrive; delta for observed `bot` MUST arrive.
        let _ = h.deltas.send(Arc::new(Delta {
            agent: "secret".into(),
            session: SessionKey {
                plugin: "trigger_only".into(),
                name: "s-sec".into(),
            },
            run_id: RunId("run_sec".into()),
            message_id: MessageId("msg_sec".into()),
            turn: 1,
            text: "hidden".into(),
        }));
        let _ = h.deltas.send(Arc::new(Delta {
            agent: "bot".into(),
            session: SessionKey {
                plugin: "trigger_only".into(),
                name: "s-bot".into(),
            },
            run_id: RunId("run_bot".into()),
            message_id: MessageId("msg_bot".into()),
            turn: 1,
            text: "visible".into(),
        }));

        let ev = hook_conn.next_notification().await;
        assert_eq!(ev["method"], "event");
        assert_eq!(ev["params"]["type"], "message.delta");
        assert_eq!(ev["params"]["agent"], "bot");
        assert_eq!(ev["params"]["data"]["text"], "visible");
        assert!(ev["params"].get("cursor").is_none());
        assert!(ev["params"].get("metadata").is_none());

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ws_observer_and_own_view_and_filters_for_model_completed_and_session_reset() {
    use weftline::types::Usage;

    timeout(Duration::from_secs(15), async {
        let h = Harness::start().await;

        // Owner (`discord`) subscribes with wildcard filter `model.*` and `session.*`,
        // plus a second subscription with omitted `types` (must get everything).
        let (mut owner, _) = h.connect_initialized("tok-discord", &[]).await;
        owner
            .call(
                "events.subscribe",
                json!({
                    "name": "wild",
                    "from": "earliest",
                    "filter": { "origin": "self", "types": ["model.*", "session.*"] }
                }),
            )
            .await
            .unwrap();
        owner
            .call(
                "events.subscribe",
                json!({
                    "name": "exact",
                    "from": "earliest",
                    "filter": { "origin": "self", "types": ["model.completed", "session.reset"] }
                }),
            )
            .await
            .unwrap();
        owner
            .call(
                "events.subscribe",
                json!({
                    "name": "all",
                    "from": "earliest",
                    "filter": { "origin": "self" }
                }),
            )
            .await
            .unwrap();

        // Observer (`observer` observes `bot`) subscribes with `origin: "any"`.
        let (mut obs, _) = h.connect_initialized("tok-observer", &[]).await;
        obs.call(
            "events.subscribe",
            json!({
                "name": "obs-ms",
                "from": "earliest",
                "filter": { "origin": "any", "types": ["model.*", "session.*"] }
            }),
        )
        .await
        .unwrap();

        // Create a run with metadata, record a reply with usage, complete it, and reset the session.
        let run_id = write_store_run(
            &h.store,
            "discord",
            "bot",
            "s-ws",
            "ws-req-1",
            Some(json!({ "client_turn": "7" })),
        )
        .await;
        h.store.begin_run(&run_id).await.unwrap();
        h.store.finish_before(&run_id).await.unwrap();
        let msg_id = MessageId("msg_ws_1".into());
        h.store
            .record_reply(
                &run_id,
                1,
                &msg_id,
                &ChatReply {
                    text: None,
                    reasoning: None,
                    calls: Vec::new(),
                    usage: Some(Usage {
                        prompt_tokens: Some(77),
                        completion_tokens: Some(12),
                        cached_tokens: Some(0),
                        reasoning_tokens: None,
                    }),
                },
            )
            .await
            .unwrap();
        h.store.complete_run(&run_id).await.unwrap();
        h.store
            .reset_session(&SessionKey {
                plugin: "discord".into(),
                name: "s-ws".into(),
            })
            .await
            .unwrap();

        // Collect owner notifications across the 3 subscriptions:
        // wild: 2 (model.completed, session.reset)
        // exact: 2 (model.completed, session.reset)
        // all: 5 (run.queued, run.started, model.completed, run.completed, session.reset)
        let mut by_sub: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for _ in 0..9 {
            let n = owner.next_notification().await;
            assert_eq!(n["method"], "event");
            let sub = n["params"]["subscription"].as_str().unwrap().to_owned();
            by_sub.entry(sub).or_default().push(n["params"].clone());
        }

        for sub_name in ["wild", "exact"] {
            let evs = &by_sub[sub_name];
            assert_eq!(evs.len(), 2, "sub={sub_name}");
            assert_eq!(evs[0]["type"], "model.completed");
            assert_eq!(evs[0]["run_id"], run_id.as_str());
            assert_eq!(evs[0]["metadata"], json!({ "client_turn": "7" }));
            assert_eq!(
                evs[0]["data"],
                json!({
                    "message_id": "msg_ws_1",
                    "turn": 1,
                    "usage": {
                        "prompt_tokens": 77,
                        "completion_tokens": 12,
                        "cached_tokens": 0,
                        "reasoning_tokens": null,
                    }
                })
            );

            assert_eq!(evs[1]["type"], "session.reset");
            assert_eq!(evs[1]["agent"], "bot");
            assert_eq!(evs[1]["session"], "discord/s-ws");
            assert_eq!(evs[1]["run_id"], Value::Null);
            assert!(evs[1].get("metadata").is_none());
            assert_eq!(evs[1]["data"], json!({}));
        }
        let all_types: Vec<&str> = by_sub["all"]
            .iter()
            .map(|e| e["type"].as_str().unwrap())
            .collect();
        assert_eq!(
            all_types,
            vec![
                "run.queued",
                "run.started",
                "model.completed",
                "run.completed",
                "session.reset",
            ]
        );

        // Observer receives both events, with metadata stripped from model.completed
        // and run_id: null / no metadata on session.reset.
        let obs_mc = obs.next_notification().await;
        assert_eq!(obs_mc["params"]["type"], "model.completed");
        assert_eq!(obs_mc["params"]["run_id"], run_id.as_str());
        assert!(obs_mc["params"].get("metadata").is_none());
        assert_eq!(
            obs_mc["params"]["data"]["usage"],
            json!({
                "prompt_tokens": 77,
                "completion_tokens": 12,
                "cached_tokens": 0,
                "reasoning_tokens": null,
            })
        );

        let obs_sr = obs.next_notification().await;
        assert_eq!(obs_sr["params"]["type"], "session.reset");
        assert_eq!(obs_sr["params"]["agent"], "bot");
        assert_eq!(obs_sr["params"]["session"], "discord/s-ws");
        assert_eq!(obs_sr["params"]["run_id"], Value::Null);
        assert!(obs_sr["params"].get("metadata").is_none());
        assert_eq!(obs_sr["params"]["data"], json!({}));

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn model_before_handshake_permission_and_hook_read_params() {
    timeout(Duration::from_secs(10), async {
        let dir = TempDir::new().unwrap();
        let mut settings = test_settings(dir.path().join("weftline.db"), 1024 * 1024);
        settings.plugins.insert(
            "compactor".into(),
            PluginSettings {
                token: Secret::new("tok-compactor"),
                can_trigger: false,
                can_subscribe: false,
                hooks: BTreeSet::from([HookPoint::ModelBefore]),
                agents: BTreeSet::new(),
                observe: BTreeSet::new(),
                context: BTreeSet::new(),
            },
        );
        let h = Harness::start_with_settings(dir, settings).await;

        // Plugin with `hook:model.before` registers `model.before` cleanly and receives permission in reply.
        let (mut c, init) = h
            .connect_initialized("tok-compactor", &["model.before"])
            .await;
        assert_eq!(init["plugin"], "compactor");
        assert_eq!(init["permissions"], json!(["hook:model.before"]));

        // `hook.read` with malformed params -> -32602.
        let err = c
            .call("hook.read", json!({ "hook_id": 123 }))
            .await
            .unwrap_err();
        assert_eq!(err["code"], -32602);

        // `hook.read` on unknown hook_id -> not_found.
        let err = c
            .call("hook.read", json!({ "hook_id": "hook_missing" }))
            .await
            .unwrap_err();
        assert_eq!(err["data"]["code"], "not_found");

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn steer_http_status_and_ws_run_steered_observer_and_own_view() {
    use weftline::ports::SteerPolicy;

    timeout(Duration::from_secs(15), async {
        let h = Harness::start().await;
        let http = reqwest::Client::new();

        // 1. HTTP POST /v1/runs status mapping for steer:
        //    steered=true -> 200 OK; steered=false -> 201 Created; duplicate -> 200 OK.
        h.api.set_start_reply(Ok(Accepted {
            run_id: RunId("run_s1".into()),
            status: RunStatus::Running,
            duplicate: false,
            steered: Some(true),
        }));
        let resp = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("tok-discord")
            .json(&json!({
                "agent": "bot",
                "session": "s-http",
                "request_id": "http-st-1",
                "input": [{ "type": "text", "text": "steer me" }],
                "when_busy": "steer",
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body,
            json!({
                "run_id": "run_s1",
                "status": "running",
                "duplicate": false,
                "steered": true,
            })
        );

        h.api.set_start_reply(Ok(Accepted {
            run_id: RunId("run_s2".into()),
            status: RunStatus::Queued,
            duplicate: false,
            steered: Some(false),
        }));
        let resp = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("tok-discord")
            .json(&json!({
                "agent": "bot",
                "session": "s-http",
                "request_id": "http-st-2",
                "input": [{ "type": "text", "text": "fallback" }],
                "when_busy": "steer",
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["steered"], json!(false));

        // 2. WebSocket own vs observer view of `run.steered` with `types: ["run.*"]`.
        let (mut owner, _) = h.connect_initialized("tok-discord", &[]).await;
        owner
            .call(
                "events.subscribe",
                json!({
                    "name": "own-run-star",
                    "from": "earliest",
                    "filter": { "origin": "self", "types": ["run.*"] }
                }),
            )
            .await
            .unwrap();
        let (mut obs, _) = h.connect_initialized("tok-observer", &[]).await;
        obs.call(
            "events.subscribe",
            json!({
                "name": "obs-run-star",
                "from": "earliest",
                "filter": { "origin": "any", "types": ["run.*"] }
            }),
        )
        .await
        .unwrap();

        let run_id = write_store_run(
            &h.store,
            "discord",
            "bot",
            "s-ws-st",
            "ws-st-run",
            Some(json!({ "run_only": 1 })),
        )
        .await;
        h.store.begin_run(&run_id).await.unwrap();
        h.store
            .create_run(
                NewRun {
                    plugin: "discord".into(),
                    agent: "bot".into(),
                    session: Some("s-ws-st".into()),
                    request_id: "ws-st-msg".into(),
                    fingerprint: "fp-ws-st-msg".into(),
                    input: vec![InputPart::Text {
                        text: "steer text".into(),
                    }],
                    context: Context::new(),
                    metadata: Some(json!({ "steer_meta": "yes" })),
                    when_busy: WhenBusy::Steer,
                },
                100,
                &[],
                Some(SteerPolicy {
                    has_run_before_gate: false,
                    max_turns: 10,
                    model_vision: false,
                }),
            )
            .await
            .unwrap();
        h.store.deliver_steered(&run_id, 1).await.unwrap();

        // Owner receives run.queued, run.started, run.steered (with request_id + steering metadata).
        let mut own_steered = None;
        for _ in 0..3 {
            let n = owner.next_notification().await;
            if n["params"]["type"] == "run.steered" {
                own_steered = Some(n["params"].clone());
            }
        }
        let own_ev = own_steered.expect("owner must receive run.steered under run.*");
        assert_eq!(own_ev["run_id"], run_id.as_str());
        assert_eq!(
            own_ev["data"],
            json!({ "request_id": "ws-st-msg", "turn": 1 })
        );
        assert_eq!(own_ev["metadata"], json!({ "steer_meta": "yes" }));

        // Observer receives run.steered with ONLY `{ "turn": 1 }` and NO metadata.
        let mut obs_steered = None;
        for _ in 0..3 {
            let n = obs.next_notification().await;
            if n["params"]["type"] == "run.steered" {
                obs_steered = Some(n["params"].clone());
            }
        }
        let obs_ev = obs_steered.expect("observer must receive run.steered under run.*");
        assert_eq!(obs_ev["run_id"], run_id.as_str());
        assert_eq!(obs_ev["data"], json!({ "turn": 1 }));
        assert!(obs_ev.get("metadata").is_none());

        h.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn post_blobs_validation_limits_auth_chunked_and_image_inputs_ws_http() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weftline::types::MAX_TOOL_IMAGE_BYTES;

    timeout(TEST_TIMEOUT, async {
        // Use a small max_message_bytes (64 KiB) to prove /v1/blobs has its own 5 MiB limit.
        let h = Harness::start_with_max_bytes(64 * 1024).await;
        let http = reqwest::Client::new();
        let blobs_url = h.http_url("/v1/blobs");

        let png = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 1, 2, 3];
        let jpeg = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10];
        let webp = b"RIFF\x04\x00\x00\x00WEBP\x01\x02".to_vec();

        // 1. Auth errors: no token and wrong token -> 401.
        let r = http
            .post(&blobs_url)
            .header("content-type", "image/png")
            .body(png.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        let r = http
            .post(&blobs_url)
            .bearer_auth("wrong-token-0123456789")
            .header("content-type", "image/png")
            .body(png.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

        // 2. Permission error: plugin without trigger -> 403.
        let r = http
            .post(&blobs_url)
            .bearer_auth("tok-observer")
            .header("content-type", "image/png")
            .body(png.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::FORBIDDEN);

        // 3. Valid PNG, JPEG, WebP -> 201 Created with { blob_id, mime_type, size }.
        for (mime, body) in [
            ("image/png", png.clone()),
            ("image/jpeg", jpeg.clone()),
            ("image/webp", webp.clone()),
        ] {
            let r = http
                .post(&blobs_url)
                .bearer_auth("tok-discord")
                .header("content-type", mime)
                .body(body.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::CREATED, "mime={mime}");
            let v: Value = r.json().await.unwrap();
            assert!(v["blob_id"].as_str().unwrap().starts_with("blob_"));
            assert_eq!(v["mime_type"], mime);
            assert_eq!(v["size"], body.len());
        }

        // 4. Missing Content-Type, unsupported Content-Type, empty body, magic-byte mismatch -> 400 invalid.
        let r = http
            .post(&blobs_url)
            .bearer_auth("tok-discord")
            .body(png.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let v: Value = r.json().await.unwrap();
        assert_eq!(v["error"]["code"], "invalid");

        let r = http
            .post(&blobs_url)
            .bearer_auth("tok-discord")
            .header("content-type", "image/gif")
            .body(b"GIF89a".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(r.json::<Value>().await.unwrap()["error"]["code"], "invalid");

        let r = http
            .post(&blobs_url)
            .bearer_auth("tok-discord")
            .header("content-type", "image/png")
            .body(Vec::<u8>::new())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(r.json::<Value>().await.unwrap()["error"]["code"], "invalid");

        let r = http
            .post(&blobs_url)
            .bearer_auth("tok-discord")
            .header("content-type", "image/jpeg")
            .body(png.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(r.json::<Value>().await.unwrap()["error"]["code"], "invalid");

        // 5. Exactly 5 MiB succeeds even though max_message_bytes is 64 KiB!
        let mut exact_5mib = png.clone();
        exact_5mib.resize(MAX_TOOL_IMAGE_BYTES, 0x42);
        let r = http
            .post(&blobs_url)
            .bearer_auth("tok-discord")
            .header("content-type", "image/png")
            .body(exact_5mib)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::CREATED);
        assert_eq!(
            r.json::<Value>().await.unwrap()["size"],
            MAX_TOOL_IMAGE_BYTES
        );

        // 6. 5 MiB + 1 byte WITH Content-Length -> 413 invalid.
        let mut over_5mib = png.clone();
        over_5mib.resize(MAX_TOOL_IMAGE_BYTES + 1, 0x42);
        let r = http
            .post(&blobs_url)
            .bearer_auth("tok-discord")
            .header("content-type", "image/png")
            .body(over_5mib)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(r.json::<Value>().await.unwrap()["error"]["code"], "invalid");

        // 7. 5 MiB + 1 byte WITHOUT Content-Length (Transfer-Encoding: chunked) -> 413 invalid.
        {
            let mut stream = tokio::net::TcpStream::connect(h.addr).await.unwrap();
            let headers = format!(
                "POST /v1/blobs HTTP/1.1\r\n\
                 Host: {}\r\n\
                 Authorization: Bearer tok-discord\r\n\
                 Content-Type: image/png\r\n\
                 Transfer-Encoding: chunked\r\n\
                 Connection: close\r\n\r\n",
                h.addr
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            let chunk_size = 64 * 1024;
            let mut first = png.clone();
            first.resize(chunk_size, 0x55);
            let chunk = vec![0x55u8; chunk_size];
            // 80 * 64 KiB = 5 MiB; send 81 chunks (5 MiB + 64 KiB) or stop early if server closes.
            let mut sent_all = true;
            for idx in 0..81 {
                let data = if idx == 0 { &first } else { &chunk };
                let prefix = format!("{:x}\r\n", data.len());
                if stream.write_all(prefix.as_bytes()).await.is_err()
                    || stream.write_all(data).await.is_err()
                    || stream.write_all(b"\r\n").await.is_err()
                {
                    sent_all = false;
                    break;
                }
            }
            if sent_all {
                let _ = stream.write_all(b"0\r\n\r\n").await;
            }
            let mut resp_buf = Vec::new();
            let _ = stream.read_to_end(&mut resp_buf).await;
            let resp_text = String::from_utf8_lossy(&resp_buf);
            assert!(
                resp_text.starts_with("HTTP/1.1 413"),
                "expected 413 for chunked >5 MiB, got: {resp_text}"
            );
            assert!(
                resp_text.contains("\"code\":\"invalid\""),
                "expected invalid error code: {resp_text}"
            );
        }

        // 8. Overloaded -> 429 overloaded.
        h.api.set_upload_reply(Some(Err(ApiError::Overloaded)));
        let r = http
            .post(&blobs_url)
            .bearer_auth("tok-discord")
            .header("content-type", "image/png")
            .body(png.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "overloaded"
        );
        h.api.set_upload_reply(None);

        // 9. Image-only, mixed order, and 10-image inputs accepted on both WS and HTTP.
        let mut ws = h.connect("tok-discord").await;
        ws.call("initialize", json!({ "versions": [1], "hooks": [] }))
            .await
            .unwrap();

        let image_only = json!({
            "agent": "bot",
            "request_id": "img-only-ws",
            "input": [{ "type": "image", "blob_id": "blob_1" }]
        });
        ws.call("run.start", image_only)
            .await
            .expect("ws image-only must succeed");

        let mixed = json!({
            "agent": "bot",
            "request_id": "img-mixed-http",
            "input": [
                { "type": "text", "text": "before" },
                { "type": "image", "blob_id": "blob_a" },
                { "type": "text", "text": "middle" },
                { "type": "image", "blob_id": "blob_b" },
                { "type": "text", "text": "after" }
            ]
        });
        let r = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("tok-discord")
            .json(&mixed)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::CREATED);

        let ten_images = json!({
            "agent": "bot",
            "request_id": "img-10-http",
            "input": (0..10).map(|i| json!({ "type": "image", "blob_id": format!("blob_{i}") })).collect::<Vec<_>>()
        });
        let r = http
            .post(h.http_url("/v1/runs"))
            .bearer_auth("tok-discord")
            .json(&ten_images)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::CREATED);

        // Check that FakeCoreApi received the exact mixed part order.
        let started = h.api.started_runs();
        let mixed_run = started
            .iter()
            .find(|r| r.request_id == "img-mixed-http")
            .unwrap();
        assert_eq!(
            mixed_run.input,
            vec![
                InputPart::Text {
                    text: "before".into()
                },
                InputPart::Image {
                    blob_id: weftline::types::BlobId("blob_a".into())
                },
                InputPart::Text {
                    text: "middle".into()
                },
                InputPart::Image {
                    blob_id: weftline::types::BlobId("blob_b".into())
                },
                InputPart::Text {
                    text: "after".into()
                },
            ]
        );

        h.shutdown().await;
    })
    .await
    .unwrap();
}
