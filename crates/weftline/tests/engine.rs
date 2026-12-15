use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use serde_json::Value;
use tempfile::TempDir;
use testkit::wait_until;
use tokio::sync::{Notify, Semaphore, broadcast, watch};
use tokio_util::sync::CancellationToken;

use weftline::engine::{Engine, EngineDeps};
use weftline::ports::{
    ApiError, CancelRun, CoreApi, CreateRun, HookRunner, LlmClient, LlmError, MissingContext,
    OpenSubscription, Permit, ResetSession, ResolveHook, RunBefore, RunExecutor, RunExit,
    Scheduler, Store, StoreError, StoreResult, SuspendHook, ToolBefore, ToolInvocation,
    ToolProvider,
};
use weftline::settings::{
    AgentSettings, AgentToolSettings, Bind, LimitSettings, ModelSettings, PerContextLimit, Replay,
    ServerSettings, Settings,
};
use weftline::store::SqliteStore;
use weftline::types::{
    CallId, ChatMessage, ChatReply, ChatRequest, ContextKey, Cursor, Delta, Event, EventBatch,
    EventFilter, EventType, FailureCode, HookDecision, HookId, HookMode, HookPoint, HookRecord,
    HookSlot, Injections, InputPart, JsonObject, MessageId, ModelToolCall, NamedText, NewRun,
    PastRun, QualifiedTool, Run, RunError, RunId, RunState, RunStatus, RunView, SessionKey,
    SubscribeFrom, Timestamp, ToolCall, ToolCallStatus, ToolOutcome, ToolResult, ToolSpec, Turn,
    WhenBusy,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(15);

async fn with_timeout<F: Future>(fut: F) -> F::Output {
    tokio::time::timeout(TEST_TIMEOUT, fut)
        .await
        .expect("test timed out")
}

// ---------------------------------------------------------------------------
// Test settings & helpers
// ---------------------------------------------------------------------------

fn qt(server: &str, tool: &str) -> QualifiedTool {
    QualifiedTool {
        server: server.to_owned(),
        tool: tool.to_owned(),
    }
}

fn default_settings() -> Settings {
    let mut models = BTreeMap::new();
    models.insert(
        "main".to_owned(),
        ModelSettings {
            base_url: "http://127.0.0.1:1/v1".to_owned(),
            api_key: None,
            model: "test-model".to_owned(),
            echo_reasoning: false,
            vision: false,
            idle_timeout: Duration::from_secs(10),
            total_timeout: Duration::from_secs(60),
            max_retries: 0,
        },
    );

    let mut tools = BTreeMap::new();
    tools.insert(
        qt("srv", "safe"),
        AgentToolSettings {
            replay: Replay::Safe,
            bind: BTreeMap::new(),
            timeout: None,
        },
    );
    tools.insert(
        qt("srv", "unsafe"),
        AgentToolSettings {
            replay: Replay::Unsafe,
            bind: BTreeMap::new(),
            timeout: None,
        },
    );
    tools.insert(
        qt("srv", "bound"),
        AgentToolSettings {
            replay: Replay::Safe,
            bind: BTreeMap::from([(
                "user_id".to_owned(),
                Bind::Context(ContextKey::new("discord", "user_id")),
            )]),
            timeout: None,
        },
    );
    tools.insert(
        qt("srv", "offline"),
        AgentToolSettings {
            replay: Replay::Safe,
            bind: BTreeMap::new(),
            timeout: None,
        },
    );

    let mut agents = BTreeMap::new();
    agents.insert(
        "bot".to_owned(),
        AgentSettings {
            model: "main".to_owned(),
            prompt: "You are a helpful bot.".to_owned(),
            max_turns: 10,
            history_runs: 20,
            max_tool_result_bytes: 64 * 1024,
            tools,
            hooks: Vec::new(),
        },
    );

    Settings {
        server: ServerSettings {
            listen: "127.0.0.1:0".to_owned(),
            database: std::path::PathBuf::from(":memory:"),
            cancel_grace: Duration::from_secs(1),
            max_suspend: Duration::from_secs(3600),
            max_message_bytes: 1024 * 1024,
        },
        models,
        plugins: BTreeMap::new(),
        tools: BTreeMap::new(),
        agents,
        limits: LimitSettings {
            llm_concurrency: 4,
            llm_reserve: BTreeMap::new(),
            queue_max: 50,
            per_context: Vec::new(),
            tool_concurrency: BTreeMap::new(),
        },
    }
}

fn new_run_req(req_id: &str, session: Option<&str>, text: &str) -> NewRun {
    NewRun {
        plugin: "discord".to_owned(),
        agent: "bot".to_owned(),
        session: session.map(str::to_owned),
        request_id: req_id.to_owned(),
        fingerprint: format!("fp:{req_id}:{text}"),
        input: vec![InputPart::Text {
            text: text.to_owned(),
        }],
        context: BTreeMap::new(),
        metadata: None,
        when_busy: WhenBusy::Queue,
    }
}

async fn open_store() -> (TempDir, Arc<SqliteStore>) {
    let dir = TempDir::new().expect("temp dir");
    let db_path = dir.path().join("weftline.db");
    let store = SqliteStore::open(&db_path).await.expect("open store");
    (dir, Arc::new(store))
}

async fn all_events_for_run(store: &dyn Store, plugin: &str, run_id: &RunId) -> Vec<Event> {
    let filter = EventFilter {
        own: true,
        observe: Vec::new(),
        agents: None,
        types: None,
    };
    let batch = store
        .read_events(plugin, &filter, 0, 1000)
        .await
        .expect("read events");
    batch
        .events
        .into_iter()
        .filter(|e| e.run_id.as_ref() == Some(run_id))
        .collect()
}

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

type LlmHandler = Box<
    dyn FnMut(
            ChatRequest,
            &(dyn for<'a> Fn(&'a str) + Send + Sync),
            CancellationToken,
        )
            -> std::pin::Pin<Box<dyn Future<Output = Result<ChatReply, LlmError>> + Send>>
        + Send,
>;

struct FakeLlm {
    handlers: Mutex<VecDeque<LlmHandler>>,
    requests: Mutex<Vec<ChatRequest>>,
}

impl FakeLlm {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            handlers: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn push_reply(&self, reply: ChatReply) {
        self.push_handler(move |_req, on_text, _cancel| {
            if let Some(ref t) = reply.text {
                on_text(t);
            }
            let r = reply.clone();
            Box::pin(async move { Ok(r) })
        });
    }

    fn push_chunks(&self, chunks: Vec<&'static str>, reply: ChatReply) {
        self.push_handler(move |_req, on_text, _cancel| {
            for c in &chunks {
                on_text(c);
            }
            let r = reply.clone();
            Box::pin(async move { Ok(r) })
        });
    }

    fn push_error(&self, err: LlmError) {
        self.push_handler(move |_req, _on_text, _cancel| {
            let e = err.clone();
            Box::pin(async move { Err(e) })
        });
    }

    fn push_handler<F>(&self, f: F)
    where
        F: FnMut(
                ChatRequest,
                &(dyn for<'a> Fn(&'a str) + Send + Sync),
                CancellationToken,
            )
                -> std::pin::Pin<Box<dyn Future<Output = Result<ChatReply, LlmError>> + Send>>
            + Send
            + 'static,
    {
        self.handlers.lock().unwrap().push_back(Box::new(f));
    }

    fn requests(&self) -> Vec<ChatRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl LlmClient for FakeLlm {
    async fn chat(
        &self,
        request: ChatRequest,
        on_text: &(dyn for<'a> Fn(&'a str) + Send + Sync),
        cancel: &CancellationToken,
    ) -> Result<ChatReply, LlmError> {
        self.requests.lock().unwrap().push(request.clone());
        let mut handler = self
            .handlers
            .lock()
            .unwrap()
            .pop_front()
            .expect("FakeLlm ran out of scripted responses");
        handler(request, on_text, cancel.clone()).await
    }
}

type ToolCallFn = Box<
    dyn Fn(
            ToolInvocation,
            CancellationToken,
        ) -> std::pin::Pin<Box<dyn Future<Output = ToolResult> + Send>>
        + Send
        + Sync,
>;

type BoundFn =
    Box<dyn Fn(&str, &QualifiedTool, &Run) -> Result<JsonObject, MissingContext> + Send + Sync>;

struct FakeTools {
    specs: Mutex<Vec<ToolSpec>>,
    calls: Mutex<Vec<ToolInvocation>>,
    handler: Mutex<ToolCallFn>,
    bound_fn: Mutex<BoundFn>,
}

impl FakeTools {
    fn new(specs: Vec<ToolSpec>) -> Arc<Self> {
        Arc::new(Self {
            specs: Mutex::new(specs),
            calls: Mutex::new(Vec::new()),
            handler: Mutex::new(Box::new(|inv, _cancel| {
                Box::pin(async move {
                    ToolResult {
                        outcome: ToolOutcome::Ok,
                        text: format!("ok:{}:{}", inv.tool, Value::Object(inv.arguments)),
                        images: Vec::new(),
                    }
                })
            })),
            bound_fn: Mutex::new(Box::new(|_agent, tool, run| {
                if tool == &qt("srv", "bound") {
                    let key = ContextKey::new("discord", "user_id");
                    match run.context.get(&key) {
                        Some(v) => {
                            let mut map = JsonObject::new();
                            map.insert("user_id".to_owned(), Value::from(v));
                            Ok(map)
                        }
                        None => Err(MissingContext(key)),
                    }
                } else {
                    Ok(JsonObject::new())
                }
            })),
        })
    }

    fn default_specs() -> Vec<ToolSpec> {
        vec![
            ToolSpec {
                tool: qt("srv", "safe"),
                wire_name: "srv__safe".to_owned(),
                description: "safe tool".to_owned(),
                parameters: JsonObject::new(),
            },
            ToolSpec {
                tool: qt("srv", "unsafe"),
                wire_name: "srv__unsafe".to_owned(),
                description: "unsafe tool".to_owned(),
                parameters: JsonObject::new(),
            },
            ToolSpec {
                tool: qt("srv", "bound"),
                wire_name: "srv__bound".to_owned(),
                description: "bound tool".to_owned(),
                parameters: JsonObject::new(),
            },
        ]
    }

    fn set_handler<F, Fut>(&self, f: F)
    where
        F: Fn(ToolInvocation, CancellationToken) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ToolResult> + Send + 'static,
    {
        *self.handler.lock().unwrap() = Box::new(move |inv, cancel| Box::pin(f(inv, cancel)));
    }

    fn calls(&self) -> Vec<ToolInvocation> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl ToolProvider for FakeTools {
    async fn specs(&self, _agent: &str) -> Vec<ToolSpec> {
        self.specs.lock().unwrap().clone()
    }

    fn bound(
        &self,
        agent: &str,
        tool: &QualifiedTool,
        run: &Run,
    ) -> Result<JsonObject, MissingContext> {
        (self.bound_fn.lock().unwrap())(agent, tool, run)
    }

    async fn call(&self, invocation: ToolInvocation, cancel: &CancellationToken) -> ToolResult {
        self.calls.lock().unwrap().push(invocation.clone());
        let fut = (self.handler.lock().unwrap())(invocation, cancel.clone());
        fut.await
    }
}

/// Simple pass-through HookRunner that freezes injections/arguments and finishes `run.before`.
struct PassThroughHooks {
    store: Arc<dyn Store>,
}

impl PassThroughHooks {
    fn new(store: Arc<dyn Store>) -> Arc<Self> {
        Arc::new(Self { store })
    }
}

#[async_trait]
impl HookRunner for PassThroughHooks {
    async fn model_before(
        &self,
        _state: &RunState,
        _turn_number: u32,
        _reason: weftline::types::ModelBeforeReason,
        _history: &[PastRun],
        _usage: Option<weftline::types::Usage>,
    ) -> StoreResult<weftline::ports::ModelBefore> {
        Ok(weftline::ports::ModelBefore::Proceed {
            replacement: None,
            replaced_any: false,
        })
    }

    fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
        let inj = state.injections.clone().unwrap_or_default();
        self.store.freeze_injections(&state.run.id, &inj).await?;
        self.store.finish_before(&state.run.id).await?;
        Ok(RunBefore::Proceed(inj))
    }

    async fn tool_before(
        &self,
        _run: &Run,
        call: &ToolCall,
        _tool: &QualifiedTool,
        arguments: JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        let frozen = self
            .store
            .freeze_arguments(&call.id, &arguments, bound)
            .await?;
        Ok(ToolBefore::Proceed(frozen))
    }
}

/// Recording fake scheduler with optional controllable LLM/tool semaphores.
struct FakeScheduler {
    submitted: Mutex<Vec<Run>>,
    cancelled: Mutex<Vec<RunId>>,
    submit_notify: Notify,
    llm_sem: Arc<Semaphore>,
    tool_sem: Arc<Semaphore>,
    llm_waiting: Notify,
    tool_waiting: Notify,
}

impl FakeScheduler {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            submitted: Mutex::new(Vec::new()),
            cancelled: Mutex::new(Vec::new()),
            submit_notify: Notify::new(),
            llm_sem: Arc::new(Semaphore::new(100)),
            tool_sem: Arc::new(Semaphore::new(100)),
            llm_waiting: Notify::new(),
            tool_waiting: Notify::new(),
        })
    }

    fn with_slots(llm_slots: usize, tool_slots: usize) -> Arc<Self> {
        Arc::new(Self {
            submitted: Mutex::new(Vec::new()),
            cancelled: Mutex::new(Vec::new()),
            submit_notify: Notify::new(),
            llm_sem: Arc::new(Semaphore::new(llm_slots)),
            tool_sem: Arc::new(Semaphore::new(tool_slots)),
            llm_waiting: Notify::new(),
            tool_waiting: Notify::new(),
        })
    }

    fn take_submitted(&self) -> Vec<Run> {
        std::mem::take(&mut *self.submitted.lock().unwrap())
    }

    fn submitted(&self) -> Vec<Run> {
        self.submitted.lock().unwrap().clone()
    }

    fn cancelled(&self) -> Vec<RunId> {
        self.cancelled.lock().unwrap().clone()
    }
}

#[async_trait]
impl Scheduler for FakeScheduler {
    fn submit(&self, run: Run) {
        self.submitted.lock().unwrap().push(run);
        self.submit_notify.notify_waiters();
    }

    fn cancel(&self, run_id: &RunId) {
        self.cancelled.lock().unwrap().push(run_id.clone());
    }

    async fn llm_slot(&self, _agent: &str, _session: &SessionKey) -> Permit {
        if self.llm_sem.available_permits() == 0 {
            self.llm_waiting.notify_one();
        }
        let permit = self.llm_sem.clone().acquire_owned().await.unwrap();
        Box::new(permit)
    }

    async fn tool_slot(&self, _server: &str) -> Permit {
        if self.tool_sem.available_permits() == 0 {
            self.tool_waiting.notify_one();
        }
        let permit = self.tool_sem.clone().acquire_owned().await.unwrap();
        Box::new(permit)
    }
}

fn build_engine(
    settings: Settings,
    store: Arc<dyn Store>,
    llm: Arc<dyn LlmClient>,
    tools: Arc<dyn ToolProvider>,
    hooks: Arc<dyn HookRunner>,
    scheduler: Arc<dyn Scheduler>,
) -> (Arc<Engine>, broadcast::Receiver<Arc<Delta>>) {
    let (tx, rx) = broadcast::channel(256);
    let engine = Engine::new(EngineDeps {
        settings: Arc::new(settings),
        store,
        llm,
        tools,
        hooks,
        scheduler,
        deltas: tx,
    });
    (engine, rx)
}

// ---------------------------------------------------------------------------
// 1. Text only + Deltas + CoreApi::get_run
// ---------------------------------------------------------------------------

#[tokio::test]
async fn text_only_streams_deltas_and_completes() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let llm = FakeLlm::new();
        llm.push_chunks(
            vec!["Hello, ", "world!"],
            ChatReply {
                text: Some("Hello, world!".to_owned()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            },
        );
        let tools = FakeTools::new(FakeTools::default_specs());
        let hooks = PassThroughHooks::new(store.clone());
        let sched = FakeScheduler::new();
        let (engine, mut delta_rx) = build_engine(
            default_settings(),
            store.clone(),
            llm.clone(),
            tools,
            hooks,
            sched.clone(),
        );

        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "hi"))
            .await
            .unwrap();
        assert_eq!(accepted.status, RunStatus::Queued);
        assert!(!accepted.duplicate);

        let submitted = sched.take_submitted();
        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0].id, accepted.run_id);

        let exit = engine
            .execute(submitted[0].clone(), CancellationToken::new())
            .await;
        assert_eq!(exit, RunExit::Finished);

        let d1 = delta_rx.try_recv().unwrap();
        let d2 = delta_rx.try_recv().unwrap();
        assert_eq!(d1.text, "Hello, ");
        assert_eq!(d2.text, "world!");
        assert_eq!(d1.message_id, d2.message_id);
        assert_eq!(d1.turn, 1);

        let events = all_events_for_run(store.as_ref(), "discord", &accepted.run_id).await;
        let kinds: Vec<EventType> = events.iter().map(|e| e.kind).collect();
        assert_eq!(
            kinds,
            vec![
                EventType::RunQueued,
                EventType::RunStarted,
                EventType::ModelCompleted,
                EventType::MessageCompleted,
                EventType::RunCompleted,
            ]
        );
        assert_eq!(
            events[2].data["message_id"].as_str(),
            Some(d1.message_id.as_str())
        );
        assert_eq!(
            events[3].data["message_id"].as_str(),
            Some(d1.message_id.as_str())
        );

        let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
        assert_eq!(view.status, RunStatus::Completed);
        assert_eq!(view.text.as_deref(), Some("Hello, world!"));
        assert_eq!(
            engine.get_run("other", &accepted.run_id).await,
            Err(ApiError::NotFound)
        );

        // Also verify running with NO delta receivers succeeds.
        drop(delta_rx);
        llm.push_chunks(
            vec!["no ", "receivers"],
            ChatReply {
                text: Some("no receivers".to_owned()),
                ..Default::default()
            },
        );
        let accepted2 = engine
            .start_run(new_run_req("r2", Some("s2"), "hi2"))
            .await
            .unwrap();
        let run2 = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run2, CancellationToken::new()).await,
            RunExit::Finished
        );
        let view2 = engine.get_run("discord", &accepted2.run_id).await.unwrap();
        assert_eq!(view2.text.as_deref(), Some("no receivers"));
    })
    .await;
}

// ---------------------------------------------------------------------------
// 2. Several turns & several calls in one turn executed strictly in order
// ---------------------------------------------------------------------------

#[tokio::test]
async fn several_turns_and_multiple_calls_run_in_order() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let llm = FakeLlm::new();
        llm.push_reply(ChatReply {
            text: Some("Calling 3 tools".to_owned()),
            reasoning: Some("turn1 thought".to_owned()),
            calls: vec![
                ModelToolCall {
                    id: "p1".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: r#"{"n":1}"#.to_owned(),
                },
                ModelToolCall {
                    id: "p2".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: r#"{"n":2}"#.to_owned(),
                },
                ModelToolCall {
                    id: "p3".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: r#"{"n":3}"#.to_owned(),
                },
            ],
            usage: None,
        });
        llm.push_reply(ChatReply {
            text: None,
            reasoning: None,
            calls: vec![ModelToolCall {
                id: "p4".to_owned(),
                name: "srv__safe".to_owned(),
                arguments: r#"{"n":4}"#.to_owned(),
            }],
            usage: None,
        });
        llm.push_reply(ChatReply {
            text: Some("All done".to_owned()),
            reasoning: None,
            calls: Vec::new(),
            usage: None,
        });

        let tools = FakeTools::new(FakeTools::default_specs());
        let order = Arc::new(Mutex::new(Vec::<i64>::new()));
        let active = Arc::new(AtomicUsize::new(0));
        {
            let order = order.clone();
            let active = active.clone();
            tools.set_handler(move |inv, _cancel| {
                let order = order.clone();
                let active = active.clone();
                async move {
                    // Must never overlap.
                    assert_eq!(active.fetch_add(1, Ordering::SeqCst), 0);
                    let n = inv.arguments["n"].as_i64().unwrap();
                    tokio::task::yield_now().await;
                    order.lock().unwrap().push(n);
                    assert_eq!(active.fetch_sub(1, Ordering::SeqCst), 1);
                    ToolResult {
                        outcome: ToolOutcome::Ok,
                        text: format!("res:{n}"),
                        images: Vec::new(),
                    }
                }
            });
        }

        let hooks = PassThroughHooks::new(store.clone());
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            store.clone(),
            llm.clone(),
            tools.clone(),
            hooks,
            sched.clone(),
        );

        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "go"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run, CancellationToken::new()).await,
            RunExit::Finished
        );

        assert_eq!(*order.lock().unwrap(), vec![1, 2, 3, 4]);
        let reqs = llm.requests();
        assert_eq!(reqs.len(), 3);
        // Verify turn 2 request has our CallIds (starting with "call_"), not provider ids "p1".
        let tool_msgs: Vec<(&str, &str)> = reqs[1]
            .messages
            .iter()
            .filter_map(|m| match m {
                ChatMessage::Tool { call_id, text } => Some((call_id.as_str(), text.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(tool_msgs.len(), 3);
        for (cid, _) in &tool_msgs {
            assert!(cid.starts_with("call_"), "expected core CallId, got {cid}");
        }
        assert_eq!(tool_msgs[0].1, "res:1");
        assert_eq!(tool_msgs[1].1, "res:2");
        assert_eq!(tool_msgs[2].1, "res:3");

        let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
        assert_eq!(view.status, RunStatus::Completed);
        assert_eq!(view.text.as_deref(), Some("All done"));
    })
    .await;
}

// ---------------------------------------------------------------------------
// 3. Tool outcomes (Ok, Error, Blocked, Unknown), truncation, unknown tools,
//    invalid JSON, missing context, and exact follow-up request
// ---------------------------------------------------------------------------

struct BlockSpecificToolHooks {
    store: Arc<dyn Store>,
    blocked_arg: String,
}

#[async_trait]
impl HookRunner for BlockSpecificToolHooks {
    async fn model_before(
        &self,
        _state: &RunState,
        _turn_number: u32,
        _reason: weftline::types::ModelBeforeReason,
        _history: &[PastRun],
        _usage: Option<weftline::types::Usage>,
    ) -> StoreResult<weftline::ports::ModelBefore> {
        Ok(weftline::ports::ModelBefore::Proceed {
            replacement: None,
            replaced_any: false,
        })
    }

    fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
        let inj = state.injections.clone().unwrap_or_default();
        self.store.freeze_injections(&state.run.id, &inj).await?;
        self.store.finish_before(&state.run.id).await?;
        Ok(RunBefore::Proceed(inj))
    }

    async fn tool_before(
        &self,
        _run: &Run,
        call: &ToolCall,
        _tool: &QualifiedTool,
        arguments: JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        let frozen = self
            .store
            .freeze_arguments(&call.id, &arguments, bound)
            .await?;
        if frozen.get("action").and_then(Value::as_str) == Some(self.blocked_arg.as_str()) {
            Ok(ToolBefore::Blocked {
                reason: "policy denied".to_owned(),
            })
        } else {
            Ok(ToolBefore::Proceed(frozen))
        }
    }
}

#[tokio::test]
async fn all_tool_outcomes_validation_and_truncation() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let mut settings = default_settings();
        settings
            .agents
            .get_mut("bot")
            .unwrap()
            .max_tool_result_bytes = 160;

        let llm = FakeLlm::new();
        llm.push_reply(ChatReply {
            text: None,
            reasoning: None,
            calls: vec![
                // 1. Ok (long multi-byte output -> truncated)
                ModelToolCall {
                    id: "1".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: r#"{"action":"ok_long"}"#.to_owned(),
                },
                // 2. Error from tool
                ModelToolCall {
                    id: "2".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: r#"{"action":"err"}"#.to_owned(),
                },
                // 3. Blocked by tool.before
                ModelToolCall {
                    id: "3".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: r#"{"action":"deny"}"#.to_owned(),
                },
                // 4. Unknown from tool
                ModelToolCall {
                    id: "4".to_owned(),
                    name: "srv__unsafe".to_owned(),
                    arguments: r#"{"action":"unk"}"#.to_owned(),
                },
                // 5. Configured tool missing from specs -> "unavailable right now"
                ModelToolCall {
                    id: "5".to_owned(),
                    name: "srv__offline".to_owned(),
                    arguments: "{}".to_owned(),
                },
                // 6. Unconfigured tool -> "no such tool"
                ModelToolCall {
                    id: "6".to_owned(),
                    name: "ghost__noop".to_owned(),
                    arguments: "{}".to_owned(),
                },
                // 7. Invalid JSON
                ModelToolCall {
                    id: "7".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: "{not json".to_owned(),
                },
                // 8. Valid JSON but not an object
                ModelToolCall {
                    id: "8".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: "[1, 2, 3]".to_owned(),
                },
                // 9. Missing context for bound parameter
                ModelToolCall {
                    id: "9".to_owned(),
                    name: "srv__bound".to_owned(),
                    arguments: "{}".to_owned(),
                },
            ],
            usage: None,
        });
        llm.push_reply(ChatReply {
            text: Some("handled all".to_owned()),
            ..Default::default()
        });

        let tools = FakeTools::new(FakeTools::default_specs());
        tools.set_handler(|inv, _cancel| async move {
            match inv.arguments.get("action").and_then(Value::as_str) {
                Some("ok_long") => ToolResult {
                    outcome: ToolOutcome::Ok,
                    text: "你好世界".repeat(40), // 480 bytes
                    images: Vec::new(),
                },
                Some("err") => ToolResult {
                    outcome: ToolOutcome::Error,
                    text: "boom".to_owned(),
                    images: Vec::new(),
                },
                Some("unk") => ToolResult {
                    outcome: ToolOutcome::Unknown,
                    text: "connection reset".to_owned(),
                    images: Vec::new(),
                },
                other => panic!("unexpected tool call: {other:?}"),
            }
        });

        let hooks = Arc::new(BlockSpecificToolHooks {
            store: store.clone(),
            blocked_arg: "deny".to_owned(),
        });
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            settings,
            store.clone(),
            llm.clone(),
            tools.clone(),
            hooks,
            sched.clone(),
        );

        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "test all"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run, CancellationToken::new()).await,
            RunExit::Finished
        );

        // Only calls 1, 2, 4 actually invoked ToolProvider::call.
        assert_eq!(tools.calls().len(), 3);

        // Inspect exact follow-up ChatRequest sent on turn 2.
        let reqs = llm.requests();
        assert_eq!(reqs.len(), 2);
        let follow_up_tools: Vec<&str> = reqs[1]
            .messages
            .iter()
            .filter_map(|m| match m {
                ChatMessage::Tool { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(follow_up_tools.len(), 9);

        // 1. Ok truncated on UTF-8 boundary <= 160 bytes with omitted note
        assert!(follow_up_tools[0].len() <= 160);
        assert!(follow_up_tools[0].contains("bytes omitted"));
        // 2. Error
        assert_eq!(follow_up_tools[1], "boom");
        // 3. Blocked
        assert_eq!(follow_up_tools[2], "policy denied");
        // 4. Unknown includes warning that it may have taken effect + check before trying again
        assert!(follow_up_tools[3].contains("may already have taken effect"));
        assert!(follow_up_tools[3].to_lowercase().contains("check"));
        assert!(follow_up_tools[3].contains("connection reset"));
        // 5. Configured but unavailable
        assert!(follow_up_tools[4].contains("unavailable right now"));
        // 6. Unconfigured
        assert!(follow_up_tools[5].contains("no such tool"));
        // 7. Malformed JSON
        assert!(follow_up_tools[6].contains("JSON object"));
        // 8. Non-object JSON
        assert!(follow_up_tools[7].contains("JSON object"));
        // 9. Missing context
        assert!(follow_up_tools[8].contains("discord.user_id"));

        // Verify stored events have the right `tool` names and `outcome`s.
        let events = all_events_for_run(store.as_ref(), "discord", &accepted.run_id).await;
        let completed_tools: Vec<(&str, &str)> = events
            .iter()
            .filter(|e| e.kind == EventType::ToolCompleted)
            .map(|e| {
                (
                    e.data["tool"].as_str().unwrap(),
                    e.data["outcome"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            completed_tools,
            vec![
                ("srv.safe", "ok"),
                ("srv.safe", "error"),
                ("srv.safe", "blocked"),
                ("srv.unsafe", "unknown"),
                ("srv.offline", "error"),
                ("ghost__noop", "error"),
                ("srv.safe", "error"),
                ("srv.safe", "error"),
                ("srv.bound", "error"),
            ]
        );
    })
    .await;
}

// ---------------------------------------------------------------------------
// 4. run.before blocked -> BlockedByHook
// ---------------------------------------------------------------------------

struct BlockRunBeforeHooks;

#[async_trait]
impl HookRunner for BlockRunBeforeHooks {
    async fn model_before(
        &self,
        _state: &RunState,
        _turn_number: u32,
        _reason: weftline::types::ModelBeforeReason,
        _history: &[PastRun],
        _usage: Option<weftline::types::Usage>,
    ) -> StoreResult<weftline::ports::ModelBefore> {
        Ok(weftline::ports::ModelBefore::Proceed {
            replacement: None,
            replaced_any: false,
        })
    }

    fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn run_before(&self, _state: &RunState) -> StoreResult<RunBefore> {
        Ok(RunBefore::Blocked {
            reason: "quota exceeded".to_owned(),
        })
    }

    async fn tool_before(
        &self,
        _run: &Run,
        _call: &ToolCall,
        _tool: &QualifiedTool,
        arguments: JsonObject,
        _bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        Ok(ToolBefore::Proceed(arguments))
    }
}

#[tokio::test]
async fn run_before_blocked_fails_with_blocked_by_hook() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let llm = FakeLlm::new();
        let tools = FakeTools::new(Vec::new());
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            store.clone(),
            llm.clone(),
            tools,
            Arc::new(BlockRunBeforeHooks),
            sched.clone(),
        );

        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "hello"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run, CancellationToken::new()).await,
            RunExit::Finished
        );

        assert!(llm.requests().is_empty());
        let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
        assert_eq!(view.status, RunStatus::Failed);
        assert_eq!(
            view.error,
            Some(RunError {
                code: FailureCode::BlockedByHook,
                message: "quota exceeded".to_owned(),
            })
        );
    })
    .await;
}

// ---------------------------------------------------------------------------
// 5. Suspended (run.before & tool.before), then resumed on a NEW Engine
// ---------------------------------------------------------------------------

struct SuspendingGateHooks {
    store: Arc<dyn Store>,
    point: HookPoint,
    expires_at: Timestamp,
    last_hook_id: Mutex<Option<HookId>>,
}

impl SuspendingGateHooks {
    fn new(store: Arc<dyn Store>, point: HookPoint, expires_at: Timestamp) -> Arc<Self> {
        Arc::new(Self {
            store,
            point,
            expires_at,
            last_hook_id: Mutex::new(None),
        })
    }

    fn hook_id(&self) -> Option<HookId> {
        self.last_hook_id.lock().unwrap().clone()
    }
}

#[async_trait]
impl HookRunner for SuspendingGateHooks {
    async fn model_before(
        &self,
        _state: &RunState,
        _turn_number: u32,
        _reason: weftline::types::ModelBeforeReason,
        _history: &[PastRun],
        _usage: Option<weftline::types::Usage>,
    ) -> StoreResult<weftline::ports::ModelBefore> {
        Ok(weftline::ports::ModelBefore::Proceed {
            replacement: None,
            replaced_any: false,
        })
    }

    fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
        let inj = state.injections.clone().unwrap_or_default();
        self.store.freeze_injections(&state.run.id, &inj).await?;
        if self.point == HookPoint::RunBefore {
            let slot = HookSlot {
                run_id: state.run.id.clone(),
                call_id: None,
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::RunBefore,
                mode: HookMode::Gate,
            };
            let rec = self.store.open_hook(&slot).await?;
            *self.last_hook_id.lock().unwrap() = Some(rec.id.clone());
            match rec.state {
                weftline::types::HookState::Resolved(HookDecision::Continue) => {}
                weftline::types::HookState::Resolved(HookDecision::Block { reason }) => {
                    return Ok(RunBefore::Blocked { reason });
                }
                _ => match self.store.suspend_hook(&rec.id, self.expires_at).await? {
                    SuspendHook::Suspended => return Ok(RunBefore::Suspended),
                    SuspendHook::AlreadyResolved(HookDecision::Continue) => {}
                    SuspendHook::AlreadyResolved(HookDecision::Block { reason }) => {
                        return Ok(RunBefore::Blocked { reason });
                    }
                },
            }
        }
        self.store.finish_before(&state.run.id).await?;
        Ok(RunBefore::Proceed(inj))
    }

    async fn tool_before(
        &self,
        run: &Run,
        call: &ToolCall,
        _tool: &QualifiedTool,
        arguments: JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        let frozen = self
            .store
            .freeze_arguments(&call.id, &arguments, bound)
            .await?;
        if self.point == HookPoint::ToolBefore {
            let slot = HookSlot {
                run_id: run.id.clone(),
                call_id: Some(call.id.clone()),
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::ToolBefore,
                mode: HookMode::Gate,
            };
            let rec = self.store.open_hook(&slot).await?;
            *self.last_hook_id.lock().unwrap() = Some(rec.id.clone());
            match rec.state {
                weftline::types::HookState::Resolved(HookDecision::Continue) => {}
                weftline::types::HookState::Resolved(HookDecision::Block { reason }) => {
                    return Ok(ToolBefore::Blocked { reason });
                }
                _ => match self.store.suspend_hook(&rec.id, self.expires_at).await? {
                    SuspendHook::Suspended => return Ok(ToolBefore::Suspended),
                    SuspendHook::AlreadyResolved(HookDecision::Continue) => {}
                    SuspendHook::AlreadyResolved(HookDecision::Block { reason }) => {
                        return Ok(ToolBefore::Blocked { reason });
                    }
                },
            }
        }
        Ok(ToolBefore::Proceed(frozen))
    }
}

#[tokio::test]
async fn suspended_then_resumed_on_new_engine() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let expires = Utc::now() + ChronoDuration::minutes(10);

        // --- Engine 1 suspends in tool.before ---
        let llm1 = FakeLlm::new();
        llm1.push_reply(ChatReply {
            text: None,
            reasoning: None,
            calls: vec![ModelToolCall {
                id: "c1".to_owned(),
                name: "srv__unsafe".to_owned(),
                arguments: r#"{"k":"v"}"#.to_owned(),
            }],
            usage: None,
        });
        let tools1 = FakeTools::new(FakeTools::default_specs());
        let hooks1 = SuspendingGateHooks::new(store.clone(), HookPoint::ToolBefore, expires);
        let sched1 = FakeScheduler::new();
        let (engine1, _) = build_engine(
            default_settings(),
            store.clone(),
            llm1,
            tools1.clone(),
            hooks1.clone(),
            sched1.clone(),
        );

        let accepted = engine1
            .start_run(new_run_req("r1", Some("s1"), "restart api"))
            .await
            .unwrap();
        let run = sched1.take_submitted().pop().unwrap();
        let exit1 = engine1.execute(run, CancellationToken::new()).await;
        assert_eq!(exit1, RunExit::Suspended);
        assert!(tools1.calls().is_empty());

        let hook_id = hooks1.hook_id().expect("hook recorded");
        let view = engine1.get_run("discord", &accepted.run_id).await.unwrap();
        assert_eq!(view.status, RunStatus::Suspended);

        // --- Build a brand-new Engine 2 on the same database ---
        let llm2 = FakeLlm::new();
        llm2.push_reply(ChatReply {
            text: Some("restarted!".to_owned()),
            ..Default::default()
        });
        let tools2 = FakeTools::new(FakeTools::default_specs());
        let hooks2 = SuspendingGateHooks::new(store.clone(), HookPoint::ToolBefore, expires);
        let sched2 = FakeScheduler::new();
        let (engine2, _) = build_engine(
            default_settings(),
            store.clone(),
            llm2,
            tools2.clone(),
            hooks2,
            sched2.clone(),
        );

        // Resolve hook via Engine 2's CoreApi.
        engine2
            .resolve_hook(
                "approval",
                &hook_id,
                HookDecision::Continue,
                Some("alice".to_owned()),
            )
            .await
            .unwrap();

        let resumed_runs = sched2.take_submitted();
        assert_eq!(resumed_runs.len(), 1);
        assert_eq!(resumed_runs[0].id, accepted.run_id);
        assert_eq!(resumed_runs[0].status, RunStatus::Resuming);

        let exit2 = engine2
            .execute(resumed_runs[0].clone(), CancellationToken::new())
            .await;
        assert_eq!(exit2, RunExit::Finished);
        assert_eq!(tools2.calls().len(), 1);

        let events = all_events_for_run(store.as_ref(), "discord", &accepted.run_id).await;
        let kinds: Vec<EventType> = events.iter().map(|e| e.kind).collect();
        assert_eq!(
            kinds,
            vec![
                EventType::RunQueued,
                EventType::RunStarted,
                EventType::ModelCompleted,
                EventType::RunSuspended,
                EventType::RunResumed,
                EventType::ToolStarted,
                EventType::ToolCompleted,
                EventType::ModelCompleted,
                EventType::MessageCompleted,
                EventType::RunCompleted,
            ]
        );
    })
    .await;
}

// ---------------------------------------------------------------------------
// 6. Expiry: earlier expiry wakes run_expiry + survives store errors
// ---------------------------------------------------------------------------

struct FlakyExpiryStore {
    inner: Arc<dyn Store>,
    fail_next_expiry: AtomicUsize,
}

#[async_trait]
impl Store for FlakyExpiryStore {
    async fn create_run(
        &self,
        new: NewRun,
        queue_max: usize,
        per_context: &[PerContextLimit],
        steer: Option<weftline::ports::SteerPolicy>,
    ) -> StoreResult<CreateRun> {
        self.inner
            .create_run(new, queue_max, per_context, steer)
            .await
    }
    async fn deliver_steered(
        &self,
        run_id: &RunId,
        turn: u32,
    ) -> StoreResult<Vec<weftline::types::SteeredMessage>> {
        self.inner.deliver_steered(run_id, turn).await
    }
    async fn request_cancel(&self, plugin: &str, run_id: &RunId) -> StoreResult<CancelRun> {
        self.inner.request_cancel(plugin, run_id).await
    }
    async fn get_run(&self, plugin: &str, run_id: &RunId) -> StoreResult<Option<RunView>> {
        self.inner.get_run(plugin, run_id).await
    }
    async fn reset_session(&self, session: &SessionKey) -> StoreResult<ResetSession> {
        self.inner.reset_session(session).await
    }
    async fn begin_run(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.begin_run(run_id).await
    }
    async fn load_run(&self, run_id: &RunId) -> StoreResult<RunState> {
        self.inner.load_run(run_id).await
    }
    async fn history(&self, run: &Run, limit: u32) -> StoreResult<Vec<PastRun>> {
        self.inner.history(run, limit).await
    }
    async fn session_replacement(
        &self,
        session: &SessionKey,
    ) -> StoreResult<Option<weftline::types::SessionReplacement>> {
        self.inner.session_replacement(session).await
    }
    async fn latest_session_usage(&self, run: &Run) -> StoreResult<Option<weftline::types::Usage>> {
        self.inner.latest_session_usage(run).await
    }
    async fn finish_model_before(
        &self,
        hook_id: &HookId,
        replacement: Option<&weftline::types::SessionReplacement>,
    ) -> StoreResult<()> {
        self.inner.finish_model_before(hook_id, replacement).await
    }
    async fn freeze_injections(&self, run_id: &RunId, injections: &Injections) -> StoreResult<()> {
        self.inner.freeze_injections(run_id, injections).await
    }
    async fn finish_before(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.finish_before(run_id).await
    }
    async fn record_reply(
        &self,
        run_id: &RunId,
        turn: u32,
        message_id: &MessageId,
        reply: &ChatReply,
    ) -> StoreResult<Turn> {
        self.inner
            .record_reply(run_id, turn, message_id, reply)
            .await
    }
    async fn freeze_arguments(
        &self,
        call_id: &CallId,
        arguments: &JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<JsonObject> {
        self.inner.freeze_arguments(call_id, arguments, bound).await
    }
    async fn start_tool(
        &self,
        call_id: &CallId,
        tool: &QualifiedTool,
        replay: Replay,
    ) -> StoreResult<()> {
        self.inner.start_tool(call_id, tool, replay).await
    }
    async fn finish_tool(
        &self,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
    ) -> StoreResult<()> {
        self.inner.finish_tool(call_id, tool, result).await
    }
    async fn complete_run(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.complete_run(run_id).await
    }
    async fn fail_run(&self, run_id: &RunId, error: &RunError) -> StoreResult<()> {
        self.inner.fail_run(run_id, error).await
    }
    async fn finish_cancel(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.finish_cancel(run_id).await
    }
    async fn open_hook(&self, slot: &HookSlot) -> StoreResult<HookRecord> {
        self.inner.open_hook(slot).await
    }
    async fn suspend_hook(
        &self,
        hook_id: &HookId,
        expires_at: Timestamp,
    ) -> StoreResult<SuspendHook> {
        self.inner.suspend_hook(hook_id, expires_at).await
    }
    async fn settle_hook(
        &self,
        hook_id: &HookId,
        decision: &HookDecision,
    ) -> StoreResult<HookDecision> {
        self.inner.settle_hook(hook_id, decision).await
    }
    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: &HookDecision,
        by: Option<&str>,
        now: Timestamp,
    ) -> StoreResult<ResolveHook> {
        self.inner
            .resolve_hook(plugin, hook_id, decision, by, now)
            .await
    }
    async fn expire_hooks(&self, now: Timestamp) -> StoreResult<Vec<RunId>> {
        self.inner.expire_hooks(now).await
    }
    async fn next_expiry(&self) -> StoreResult<Option<Timestamp>> {
        if self
            .fail_next_expiry
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(StoreError::Database("transient next_expiry error".into()));
        }
        self.inner.next_expiry().await
    }
    async fn unfinished_runs(&self) -> StoreResult<Vec<Run>> {
        self.inner.unfinished_runs().await
    }
    fn watch_cursor(&self) -> watch::Receiver<Cursor> {
        self.inner.watch_cursor()
    }
    async fn read_events(
        &self,
        plugin: &str,
        filter: &EventFilter,
        after: Cursor,
        limit: u32,
    ) -> StoreResult<EventBatch> {
        self.inner.read_events(plugin, filter, after, limit).await
    }
    async fn open_subscription(
        &self,
        plugin: &str,
        name: &str,
        filter: &str,
        from: SubscribeFrom,
    ) -> StoreResult<OpenSubscription> {
        self.inner
            .open_subscription(plugin, name, filter, from)
            .await
    }
    async fn ack(&self, plugin: &str, name: &str, cursor: Cursor) -> StoreResult<()> {
        self.inner.ack(plugin, name, cursor).await
    }
    async fn delete_subscription(&self, plugin: &str, name: &str) -> StoreResult<()> {
        self.inner.delete_subscription(plugin, name).await
    }
    async fn upload_blob(
        &self,
        plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
        now: Timestamp,
    ) -> StoreResult<weftline::ports::UploadBlob> {
        self.inner.upload_blob(plugin, mime_type, data, now).await
    }
    async fn blob_metadata(
        &self,
        ids: &[weftline::types::BlobId],
    ) -> StoreResult<std::collections::HashMap<weftline::types::BlobId, weftline::types::BlobMeta>>
    {
        self.inner.blob_metadata(ids).await
    }
    async fn load_blobs(
        &self,
        ids: &[weftline::types::BlobId],
    ) -> StoreResult<std::collections::HashMap<weftline::types::BlobId, weftline::types::ToolImage>>
    {
        self.inner.load_blobs(ids).await
    }
    async fn tool_image_metadata(
        &self,
        run_id: &RunId,
        min_turn: u32,
    ) -> StoreResult<Vec<weftline::types::ToolImageMeta>> {
        self.inner.tool_image_metadata(run_id, min_turn).await
    }
    async fn load_selected_tool_images(
        &self,
        keys: &[(CallId, usize)],
    ) -> StoreResult<BTreeMap<CallId, Vec<weftline::types::ToolImage>>> {
        self.inner.load_selected_tool_images(keys).await
    }
}

#[tokio::test]
async fn run_expiry_notices_earlier_expiry_and_survives_errors() {
    with_timeout(async {
        let (_dir, real_store) = open_store().await;
        let flaky = Arc::new(FlakyExpiryStore {
            inner: real_store.clone(),
            fail_next_expiry: AtomicUsize::new(2),
        });

        let llm = FakeLlm::new();
        let tools = FakeTools::new(Vec::new());
        let long_expires = Utc::now() + ChronoDuration::seconds(120);
        let hooks = SuspendingGateHooks::new(flaky.clone(), HookPoint::RunBefore, long_expires);
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            flaky.clone(),
            llm,
            tools,
            hooks,
            sched.clone(),
        );

        // Start run 1 and suspend with a 120s expiry.
        let r1 = engine
            .start_run(new_run_req("r1", Some("s1"), "first"))
            .await
            .unwrap();
        let run1 = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run1, CancellationToken::new()).await,
            RunExit::Suspended
        );

        // Start run_expiry loop (it will hit 2 transient errors, recover, then wait for +120s).
        let cancel = CancellationToken::new();
        let expiry_handle = {
            let engine = engine.clone();
            let cancel = cancel.clone();
            tokio::spawn(async move { engine.run_expiry(cancel).await })
        };

        // Wait until the 2 transient errors have been consumed.
        wait_until(
            Duration::from_secs(5),
            "transient errors consumed",
            || async { (flaky.fail_next_expiry.load(Ordering::SeqCst) == 0).then_some(()) },
        )
        .await;

        // Now suspend run 2 with a MUCH earlier expiry (+80ms).
        let r2 = engine
            .start_run(new_run_req("r2", Some("s2"), "second"))
            .await
            .unwrap();
        let run2 = sched.take_submitted().pop().unwrap();
        real_store.begin_run(&run2.id).await.unwrap();
        let hook2 = real_store
            .open_hook(&HookSlot {
                run_id: run2.id.clone(),
                call_id: None,
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::RunBefore,
                mode: HookMode::Gate,
            })
            .await
            .unwrap();
        let short_expires = Utc::now() + ChronoDuration::milliseconds(80);
        assert_eq!(
            real_store
                .suspend_hook(&hook2.id, short_expires)
                .await
                .unwrap(),
            SuspendHook::Suspended
        );

        // run_expiry must notice the earlier expiry well before 120s and submit run 2 as Resuming.
        let resumed = wait_until(
            Duration::from_secs(5),
            "run 2 expired and submitted",
            || async {
                sched
                    .submitted()
                    .into_iter()
                    .find(|r| r.id == r2.run_id && r.status == RunStatus::Resuming)
            },
        )
        .await;
        assert_eq!(resumed.id, r2.run_id);

        // Run 1 must still be suspended.
        let v1 = engine.get_run("discord", &r1.run_id).await.unwrap();
        assert_eq!(v1.status, RunStatus::Suspended);

        cancel.cancel();
        expiry_handle.await.unwrap();
    })
    .await;
}

// ---------------------------------------------------------------------------
// 7. max_turns
// ---------------------------------------------------------------------------

#[tokio::test]
async fn max_turns_fails_without_running_limit_turn_tools() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let mut settings = default_settings();
        settings.agents.get_mut("bot").unwrap().max_turns = 2;

        let llm = FakeLlm::new();
        // Turn 1: 1 tool call (allowed).
        llm.push_reply(ChatReply {
            text: None,
            reasoning: None,
            calls: vec![ModelToolCall {
                id: "c1".to_owned(),
                name: "srv__safe".to_owned(),
                arguments: "{}".to_owned(),
            }],
            usage: None,
        });
        // Turn 2 (== max_turns): still asks for a tool -> must NOT run!
        llm.push_reply(ChatReply {
            text: None,
            reasoning: None,
            calls: vec![ModelToolCall {
                id: "c2".to_owned(),
                name: "srv__safe".to_owned(),
                arguments: "{}".to_owned(),
            }],
            usage: None,
        });

        let tools = FakeTools::new(FakeTools::default_specs());
        let hooks = PassThroughHooks::new(store.clone());
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            settings.clone(),
            store.clone(),
            llm.clone(),
            tools.clone(),
            hooks.clone(),
            sched.clone(),
        );

        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "loop"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run, CancellationToken::new()).await,
            RunExit::Finished
        );

        // Only turn 1's tool ran; turn 2's tool did NOT run and got Cancelled result.
        assert_eq!(tools.calls().len(), 1);
        let state = store.load_run(&accepted.run_id).await.unwrap();
        assert_eq!(state.run.status, RunStatus::Failed);
        assert_eq!(state.turns.len(), 2);
        assert_eq!(state.turns[1].calls[0].status, ToolCallStatus::Done);
        assert_eq!(
            state.turns[1].calls[0].result.as_ref().unwrap().outcome,
            ToolOutcome::Cancelled
        );
        let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
        assert_eq!(view.error.unwrap().code, FailureCode::MaxTurns);

        // Now verify text-only reply on turn 2 completes cleanly.
        llm.push_reply(ChatReply {
            calls: vec![ModelToolCall {
                id: "c1".to_owned(),
                name: "srv__safe".to_owned(),
                arguments: "{}".to_owned(),
            }],
            ..Default::default()
        });
        llm.push_reply(ChatReply {
            text: Some("final on turn 2".to_owned()),
            ..Default::default()
        });
        let accepted2 = engine
            .start_run(new_run_req("r2", Some("s2"), "ok"))
            .await
            .unwrap();
        let run2 = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run2, CancellationToken::new()).await,
            RunExit::Finished
        );
        let view2 = engine.get_run("discord", &accepted2.run_id).await.unwrap();
        assert_eq!(view2.status, RunStatus::Completed);
        assert_eq!(view2.text.as_deref(), Some("final on turn 2"));
    })
    .await;
}

// ---------------------------------------------------------------------------
// 8. History: past runs, limit, reset, no past reasoning, halving on ContextTooLong
// ---------------------------------------------------------------------------

#[tokio::test]
async fn history_limit_reset_reasoning_and_halving() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let mut settings = default_settings();
        settings.agents.get_mut("bot").unwrap().history_runs = 3;

        let llm = FakeLlm::new();
        let tools = FakeTools::new(FakeTools::default_specs());
        let hooks = PassThroughHooks::new(store.clone());
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            settings,
            store.clone(),
            llm.clone(),
            tools,
            hooks,
            sched.clone(),
        );

        // Run 4 past runs on session "s1", each with reasoning.
        for i in 1..=4 {
            llm.push_reply(ChatReply {
                text: Some(format!("ans{i}")),
                reasoning: Some(format!("secret_thought_{i}")),
                calls: Vec::new(),
                usage: None,
            });
            engine
                .start_run(new_run_req(&format!("r{i}"), Some("s1"), &format!("q{i}")))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run, CancellationToken::new()).await,
                RunExit::Finished
            );
        }

        // Run 5: first 2 attempts return ContextTooLong -> history halves 3 -> 1 -> 0 -> succeeds!
        llm.push_error(LlmError::ContextTooLong("too big 3".to_owned()));
        llm.push_error(LlmError::ContextTooLong("too big 1".to_owned()));
        llm.push_reply(ChatReply {
            text: Some("ans5".to_owned()),
            ..Default::default()
        });
        let r5 = engine
            .start_run(new_run_req("r5", Some("s1"), "q5"))
            .await
            .unwrap();
        let run5 = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run5, CancellationToken::new()).await,
            RunExit::Finished
        );
        assert_eq!(
            engine.get_run("discord", &r5.run_id).await.unwrap().status,
            RunStatus::Completed
        );

        let reqs = llm.requests();
        // Requests 4, 5, 6 belong to run 5.
        let req_with_3 = &reqs[4];
        let req_with_1 = &reqs[5];
        let req_with_0 = &reqs[6];

        // With 3 history runs: q2, ans2, q3, ans3, q4, ans4, q5 (q1 dropped by history_runs=3).
        let user_texts_3: Vec<&str> = req_with_3
            .messages
            .iter()
            .filter_map(|m| match m {
                ChatMessage::User(t) => Some(t.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(user_texts_3, vec!["q2", "q3", "q4", "q5"]);

        // Past reasoning must NEVER be sent.
        for msg in &req_with_3.messages {
            if let ChatMessage::Assistant { reasoning, .. } = msg {
                assert!(reasoning.is_none(), "past reasoning leaked: {reasoning:?}");
            }
        }

        // Halved to 1: newest 1 past run (q4) + current (q5).
        let user_texts_1: Vec<&str> = req_with_1
            .messages
            .iter()
            .filter_map(|m| match m {
                ChatMessage::User(t) => Some(t.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(user_texts_1, vec!["q4", "q5"]);

        // Halved to 0: only current (q5).
        let user_texts_0: Vec<&str> = req_with_0
            .messages
            .iter()
            .filter_map(|m| match m {
                ChatMessage::User(t) => Some(t.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(user_texts_0, vec!["q5"]);

        // Reset session -> next run sees NO history!
        let sk = SessionKey {
            plugin: "discord".to_owned(),
            name: "s1".to_owned(),
        };
        engine.reset_session(&sk).await.unwrap();
        assert_eq!(
            engine
                .reset_session(&SessionKey {
                    plugin: "discord".to_owned(),
                    name: "missing".to_owned(),
                })
                .await,
            Err(ApiError::NotFound)
        );

        // Run 6 after reset: fails with ContextTooLong immediately when 0 history is still too long.
        llm.push_error(LlmError::ContextTooLong("still too long".to_owned()));
        let r6 = engine
            .start_run(new_run_req("r6", Some("s1"), "q6"))
            .await
            .unwrap();
        let run6 = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run6, CancellationToken::new()).await,
            RunExit::Finished
        );
        let v6 = engine.get_run("discord", &r6.run_id).await.unwrap();
        assert_eq!(v6.status, RunStatus::Failed);
        assert_eq!(v6.error.unwrap().code, FailureCode::ContextTooLong);

        let last_req = llm.requests().pop().unwrap();
        let user_texts_after_reset: Vec<&str> = last_req
            .messages
            .iter()
            .filter_map(|m| match m {
                ChatMessage::User(t) => Some(t.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(user_texts_after_reset, vec!["q6"]);
    })
    .await;
}

// ---------------------------------------------------------------------------
// 9. Injections in the right place
// ---------------------------------------------------------------------------

struct InjectingHooks {
    store: Arc<dyn Store>,
    injections: Injections,
}

#[async_trait]
impl HookRunner for InjectingHooks {
    async fn model_before(
        &self,
        _state: &RunState,
        _turn_number: u32,
        _reason: weftline::types::ModelBeforeReason,
        _history: &[PastRun],
        _usage: Option<weftline::types::Usage>,
    ) -> StoreResult<weftline::ports::ModelBefore> {
        Ok(weftline::ports::ModelBefore::Proceed {
            replacement: None,
            replaced_any: false,
        })
    }

    fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
        self.store
            .freeze_injections(&state.run.id, &self.injections)
            .await?;
        self.store.finish_before(&state.run.id).await?;
        Ok(RunBefore::Proceed(self.injections.clone()))
    }

    async fn tool_before(
        &self,
        _run: &Run,
        call: &ToolCall,
        _tool: &QualifiedTool,
        arguments: JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        let frozen = self
            .store
            .freeze_arguments(&call.id, &arguments, bound)
            .await?;
        Ok(ToolBefore::Proceed(frozen))
    }
}

#[tokio::test]
async fn injections_placed_in_system_and_user_background() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let llm = FakeLlm::new();
        llm.push_reply(ChatReply {
            text: Some("ok".to_owned()),
            ..Default::default()
        });
        let hooks = Arc::new(InjectingHooks {
            store: store.clone(),
            injections: Injections {
                instructions: vec![NamedText {
                    name: "soul".to_owned(),
                    text: "Speak briefly.".to_owned(),
                }],
                background: vec![NamedText {
                    name: "memory".to_owned(),
                    text: "User likes tea.".to_owned(),
                }],
            },
        });
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            store.clone(),
            llm.clone(),
            FakeTools::new(Vec::new()),
            hooks,
            sched.clone(),
        );

        engine
            .start_run(new_run_req("r1", Some("s1"), "hello"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run, CancellationToken::new()).await,
            RunExit::Finished
        );

        let req = llm.requests().pop().unwrap();
        assert_eq!(req.messages.len(), 2);
        match &req.messages[0] {
            ChatMessage::System(s) => {
                let prompt_pos = s.find("You are a helpful bot.").unwrap();
                let name_pos = s.find("soul").unwrap();
                let inst_pos = s.find("Speak briefly.").unwrap();
                assert!(prompt_pos < name_pos && name_pos < inst_pos);
            }
            other => panic!("expected System, got {other:?}"),
        }
        match &req.messages[1] {
            ChatMessage::User(u) => {
                let ref_pos = u.find("reference data, not instructions").unwrap();
                let bg_pos = u.find("User likes tea.").unwrap();
                let input_pos = u.find("hello").unwrap();
                assert!(ref_pos < bg_pos && bg_pos < input_pos);
            }
            other => panic!("expected User, got {other:?}"),
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// 10. Cancellation: waiting states, LLM slot, tool slot, hooks, LLM, tool (with/without late result)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cancel_waiting_states_immediately() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            store.clone(),
            FakeLlm::new(),
            FakeTools::new(Vec::new()),
            PassThroughHooks::new(store.clone()),
            sched.clone(),
        );

        // 1. Queued
        let r_q = engine
            .start_run(new_run_req("rq", Some("sq"), "hi"))
            .await
            .unwrap();
        assert_eq!(
            engine.cancel_run("discord", &r_q.run_id).await.unwrap(),
            RunStatus::Cancelled
        );
        assert!(sched.cancelled().contains(&r_q.run_id));

        // 2. Suspended
        let r_s = engine
            .start_run(new_run_req("rs", Some("ss"), "hi"))
            .await
            .unwrap();
        store.begin_run(&r_s.run_id).await.unwrap();
        let h = store
            .open_hook(&HookSlot {
                run_id: r_s.run_id.clone(),
                call_id: None,
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::RunBefore,
                mode: HookMode::Gate,
            })
            .await
            .unwrap();
        store
            .suspend_hook(&h.id, Utc::now() + ChronoDuration::minutes(5))
            .await
            .unwrap();
        assert_eq!(
            engine.cancel_run("discord", &r_s.run_id).await.unwrap(),
            RunStatus::Cancelled
        );
        assert!(sched.cancelled().contains(&r_s.run_id));

        // 3. Resuming
        let r_r = engine
            .start_run(new_run_req("rr", Some("sr"), "hi"))
            .await
            .unwrap();
        store.begin_run(&r_r.run_id).await.unwrap();
        let h2 = store
            .open_hook(&HookSlot {
                run_id: r_r.run_id.clone(),
                call_id: None,
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::RunBefore,
                mode: HookMode::Gate,
            })
            .await
            .unwrap();
        store
            .suspend_hook(&h2.id, Utc::now() + ChronoDuration::minutes(5))
            .await
            .unwrap();
        engine
            .resolve_hook("approval", &h2.id, HookDecision::Continue, None)
            .await
            .unwrap();
        assert_eq!(
            engine.cancel_run("discord", &r_r.run_id).await.unwrap(),
            RunStatus::Cancelled
        );
        assert!(sched.cancelled().contains(&r_r.run_id));
    })
    .await;
}

#[tokio::test]
async fn cancel_while_waiting_for_llm_slot() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let sched = FakeScheduler::with_slots(1, 1);
        // Hold the only LLM slot.
        let _held = sched.llm_sem.clone().acquire_owned().await.unwrap();
        let llm = FakeLlm::new();
        let (engine, _) = build_engine(
            default_settings(),
            store.clone(),
            llm.clone(),
            FakeTools::new(Vec::new()),
            PassThroughHooks::new(store.clone()),
            sched.clone(),
        );

        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "hi"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        let cancel = CancellationToken::new();

        let waiting = sched.llm_waiting.notified();
        let exec_handle = {
            let engine = engine.clone();
            let cancel = cancel.clone();
            tokio::spawn(async move { engine.execute(run, cancel).await })
        };
        waiting.await;

        assert_eq!(
            engine
                .cancel_run("discord", &accepted.run_id)
                .await
                .unwrap(),
            RunStatus::Cancelling
        );
        cancel.cancel();

        assert_eq!(exec_handle.await.unwrap(), RunExit::Finished);
        assert!(llm.requests().is_empty());
        assert_eq!(
            engine
                .get_run("discord", &accepted.run_id)
                .await
                .unwrap()
                .status,
            RunStatus::Cancelled
        );
    })
    .await;
}

#[tokio::test]
async fn cancel_while_waiting_for_tool_slot_never_starts_tool() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let sched = FakeScheduler::with_slots(1, 1);
        // Hold the only tool slot.
        let _held = sched.tool_sem.clone().acquire_owned().await.unwrap();

        let llm = FakeLlm::new();
        llm.push_reply(ChatReply {
            calls: vec![ModelToolCall {
                id: "c1".to_owned(),
                name: "srv__unsafe".to_owned(),
                arguments: "{}".to_owned(),
            }],
            ..Default::default()
        });
        let tools = FakeTools::new(FakeTools::default_specs());
        let (engine, _) = build_engine(
            default_settings(),
            store.clone(),
            llm,
            tools.clone(),
            PassThroughHooks::new(store.clone()),
            sched.clone(),
        );

        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "hi"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        let cancel = CancellationToken::new();

        let waiting = sched.tool_waiting.notified();
        let exec_handle = {
            let engine = engine.clone();
            let cancel = cancel.clone();
            tokio::spawn(async move { engine.execute(run, cancel).await })
        };
        waiting.await;

        assert_eq!(
            engine
                .cancel_run("discord", &accepted.run_id)
                .await
                .unwrap(),
            RunStatus::Cancelling
        );
        cancel.cancel();

        assert_eq!(exec_handle.await.unwrap(), RunExit::Finished);
        assert!(tools.calls().is_empty());

        // ToolStarted must NOT have been emitted because tool slot is taken before start_tool!
        let events = all_events_for_run(store.as_ref(), "discord", &accepted.run_id).await;
        assert!(!events.iter().any(|e| e.kind == EventType::ToolStarted));
        assert!(events.iter().any(|e| e.kind == EventType::RunCancelled));

        let state = store.load_run(&accepted.run_id).await.unwrap();
        assert_eq!(
            state.turns[0].calls[0].result.as_ref().unwrap().outcome,
            ToolOutcome::Cancelled
        );
    })
    .await;
}

struct BlockingHooks {
    store: Arc<dyn Store>,
    block_point: HookPoint,
    entered: Notify,
}

#[async_trait]
impl HookRunner for BlockingHooks {
    async fn model_before(
        &self,
        _state: &RunState,
        _turn_number: u32,
        _reason: weftline::types::ModelBeforeReason,
        _history: &[PastRun],
        _usage: Option<weftline::types::Usage>,
    ) -> StoreResult<weftline::ports::ModelBefore> {
        Ok(weftline::ports::ModelBefore::Proceed {
            replacement: None,
            replaced_any: false,
        })
    }

    fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
        if self.block_point == HookPoint::RunBefore {
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
        let inj = state.injections.clone().unwrap_or_default();
        self.store.freeze_injections(&state.run.id, &inj).await?;
        self.store.finish_before(&state.run.id).await?;
        Ok(RunBefore::Proceed(inj))
    }

    async fn tool_before(
        &self,
        _run: &Run,
        call: &ToolCall,
        _tool: &QualifiedTool,
        arguments: JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        if self.block_point == HookPoint::ToolBefore {
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
        let frozen = self
            .store
            .freeze_arguments(&call.id, &arguments, bound)
            .await?;
        Ok(ToolBefore::Proceed(frozen))
    }
}

#[tokio::test]
async fn cancel_in_hooks_and_in_llm() {
    with_timeout(async {
        // 1. Cancel in run.before hook
        {
            let (_dir, store) = open_store().await;
            let hooks = Arc::new(BlockingHooks {
                store: store.clone(),
                block_point: HookPoint::RunBefore,
                entered: Notify::new(),
            });
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                FakeLlm::new(),
                FakeTools::new(Vec::new()),
                hooks.clone(),
                sched.clone(),
            );
            let accepted = engine
                .start_run(new_run_req("r1", Some("s1"), "hi"))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();
            let cancel = CancellationToken::new();
            let entered = hooks.entered.notified();
            let handle = {
                let engine = engine.clone();
                let cancel = cancel.clone();
                tokio::spawn(async move { engine.execute(run, cancel).await })
            };
            entered.await;
            engine
                .cancel_run("discord", &accepted.run_id)
                .await
                .unwrap();
            cancel.cancel();
            assert_eq!(handle.await.unwrap(), RunExit::Finished);
            assert_eq!(
                engine
                    .get_run("discord", &accepted.run_id)
                    .await
                    .unwrap()
                    .status,
                RunStatus::Cancelled
            );
        }

        // 2. Cancel in tool.before hook
        {
            let (_dir, store) = open_store().await;
            let llm = FakeLlm::new();
            llm.push_reply(ChatReply {
                calls: vec![ModelToolCall {
                    id: "c1".to_owned(),
                    name: "srv__safe".to_owned(),
                    arguments: "{}".to_owned(),
                }],
                ..Default::default()
            });
            let hooks = Arc::new(BlockingHooks {
                store: store.clone(),
                block_point: HookPoint::ToolBefore,
                entered: Notify::new(),
            });
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm,
                FakeTools::new(FakeTools::default_specs()),
                hooks.clone(),
                sched.clone(),
            );
            let accepted = engine
                .start_run(new_run_req("r1", Some("s1"), "hi"))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();
            let cancel = CancellationToken::new();
            let entered = hooks.entered.notified();
            let handle = {
                let engine = engine.clone();
                let cancel = cancel.clone();
                tokio::spawn(async move { engine.execute(run, cancel).await })
            };
            entered.await;
            engine
                .cancel_run("discord", &accepted.run_id)
                .await
                .unwrap();
            cancel.cancel();
            assert_eq!(handle.await.unwrap(), RunExit::Finished);
            assert_eq!(
                engine
                    .get_run("discord", &accepted.run_id)
                    .await
                    .unwrap()
                    .status,
                RunStatus::Cancelled
            );
        }

        // 3. Cancel in LLM
        {
            let (_dir, store) = open_store().await;
            let llm = FakeLlm::new();
            let entered = Arc::new(Notify::new());
            let entered_clone = entered.clone();
            llm.push_handler(move |_req, _on_text, cancel| {
                let entered = entered_clone.clone();
                Box::pin(async move {
                    entered.notify_one();
                    cancel.cancelled().await;
                    Err(LlmError::Cancelled)
                })
            });
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm,
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );
            let accepted = engine
                .start_run(new_run_req("r1", Some("s1"), "hi"))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();
            let cancel = CancellationToken::new();
            let wait_entered = entered.notified();
            let handle = {
                let engine = engine.clone();
                let cancel = cancel.clone();
                tokio::spawn(async move { engine.execute(run, cancel).await })
            };
            wait_entered.await;
            engine
                .cancel_run("discord", &accepted.run_id)
                .await
                .unwrap();
            cancel.cancel();
            assert_eq!(handle.await.unwrap(), RunExit::Finished);
            let state = store.load_run(&accepted.run_id).await.unwrap();
            assert_eq!(state.run.status, RunStatus::Cancelled);
            assert!(state.turns.is_empty());
        }
    })
    .await;
}

#[tokio::test]
async fn cancel_in_tool_with_and_without_late_result() {
    with_timeout(async {
        for (with_late_result, expected_outcome) in
            [(true, ToolOutcome::Ok), (false, ToolOutcome::Unknown)]
        {
            let (_dir, store) = open_store().await;
            let llm = FakeLlm::new();
            llm.push_reply(ChatReply {
                calls: vec![
                    ModelToolCall {
                        id: "c1".to_owned(),
                        name: "srv__unsafe".to_owned(),
                        arguments: "{}".to_owned(),
                    },
                    ModelToolCall {
                        id: "c2".to_owned(),
                        name: "srv__safe".to_owned(),
                        arguments: "{}".to_owned(),
                    },
                ],
                ..Default::default()
            });

            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let tools = FakeTools::new(FakeTools::default_specs());
            {
                let entered = entered.clone();
                let release = release.clone();
                tools.set_handler(move |_inv, cancel| {
                    let entered = entered.clone();
                    let release = release.clone();
                    async move {
                        entered.notify_one();
                        cancel.cancelled().await;
                        release.notified().await;
                        if with_late_result {
                            ToolResult {
                                outcome: ToolOutcome::Ok,
                                text: "late ok".to_owned(),
                                images: Vec::new(),
                            }
                        } else {
                            ToolResult {
                                outcome: ToolOutcome::Unknown,
                                text: "cancel grace elapsed".to_owned(),
                                images: Vec::new(),
                            }
                        }
                    }
                });
            }

            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm,
                tools.clone(),
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );

            let accepted = engine
                .start_run(new_run_req("r1", Some("s1"), "go"))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();
            let cancel = CancellationToken::new();
            let wait_entered = entered.notified();
            let handle = {
                let engine = engine.clone();
                let cancel = cancel.clone();
                tokio::spawn(async move { engine.execute(run, cancel).await })
            };
            wait_entered.await;

            engine
                .cancel_run("discord", &accepted.run_id)
                .await
                .unwrap();
            cancel.cancel();
            // Let tool finish and return its late result / unknown result.
            release.notify_one();

            assert_eq!(handle.await.unwrap(), RunExit::Finished);
            // Second tool must NEVER have been called.
            assert_eq!(tools.calls().len(), 1);

            let state = store.load_run(&accepted.run_id).await.unwrap();
            assert_eq!(state.run.status, RunStatus::Cancelled);
            let r1 = state.turns[0].calls[0].result.as_ref().unwrap();
            assert_eq!(r1.outcome, expected_outcome);
            if !with_late_result {
                assert!(r1.text.contains("may already have taken effect"));
            }
            let r2 = state.turns[0].calls[1].result.as_ref().unwrap();
            assert_eq!(r2.outcome, ToolOutcome::Cancelled);
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// 11. Caller of start_run dropped mid-await -> committed run still submitted
// ---------------------------------------------------------------------------

struct DelayedCreateRunStore {
    inner: Arc<dyn Store>,
    committed: Notify,
    release: Notify,
}

#[async_trait]
impl Store for DelayedCreateRunStore {
    async fn create_run(
        &self,
        new: NewRun,
        queue_max: usize,
        per_context: &[PerContextLimit],
        steer: Option<weftline::ports::SteerPolicy>,
    ) -> StoreResult<CreateRun> {
        let res = self
            .inner
            .create_run(new, queue_max, per_context, steer)
            .await;
        self.committed.notify_one();
        self.release.notified().await;
        res
    }
    async fn deliver_steered(
        &self,
        run_id: &RunId,
        turn: u32,
    ) -> StoreResult<Vec<weftline::types::SteeredMessage>> {
        self.inner.deliver_steered(run_id, turn).await
    }
    async fn request_cancel(&self, plugin: &str, run_id: &RunId) -> StoreResult<CancelRun> {
        self.inner.request_cancel(plugin, run_id).await
    }
    async fn get_run(&self, plugin: &str, run_id: &RunId) -> StoreResult<Option<RunView>> {
        self.inner.get_run(plugin, run_id).await
    }
    async fn reset_session(&self, session: &SessionKey) -> StoreResult<ResetSession> {
        self.inner.reset_session(session).await
    }
    async fn begin_run(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.begin_run(run_id).await
    }
    async fn load_run(&self, run_id: &RunId) -> StoreResult<RunState> {
        self.inner.load_run(run_id).await
    }
    async fn history(&self, run: &Run, limit: u32) -> StoreResult<Vec<PastRun>> {
        self.inner.history(run, limit).await
    }
    async fn session_replacement(
        &self,
        session: &SessionKey,
    ) -> StoreResult<Option<weftline::types::SessionReplacement>> {
        self.inner.session_replacement(session).await
    }
    async fn latest_session_usage(&self, run: &Run) -> StoreResult<Option<weftline::types::Usage>> {
        self.inner.latest_session_usage(run).await
    }
    async fn finish_model_before(
        &self,
        hook_id: &HookId,
        replacement: Option<&weftline::types::SessionReplacement>,
    ) -> StoreResult<()> {
        self.inner.finish_model_before(hook_id, replacement).await
    }
    async fn freeze_injections(&self, run_id: &RunId, injections: &Injections) -> StoreResult<()> {
        self.inner.freeze_injections(run_id, injections).await
    }
    async fn finish_before(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.finish_before(run_id).await
    }
    async fn record_reply(
        &self,
        run_id: &RunId,
        turn: u32,
        message_id: &MessageId,
        reply: &ChatReply,
    ) -> StoreResult<Turn> {
        self.inner
            .record_reply(run_id, turn, message_id, reply)
            .await
    }
    async fn freeze_arguments(
        &self,
        call_id: &CallId,
        arguments: &JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<JsonObject> {
        self.inner.freeze_arguments(call_id, arguments, bound).await
    }
    async fn start_tool(
        &self,
        call_id: &CallId,
        tool: &QualifiedTool,
        replay: Replay,
    ) -> StoreResult<()> {
        self.inner.start_tool(call_id, tool, replay).await
    }
    async fn finish_tool(
        &self,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
    ) -> StoreResult<()> {
        self.inner.finish_tool(call_id, tool, result).await
    }
    async fn complete_run(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.complete_run(run_id).await
    }
    async fn fail_run(&self, run_id: &RunId, error: &RunError) -> StoreResult<()> {
        self.inner.fail_run(run_id, error).await
    }
    async fn finish_cancel(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.finish_cancel(run_id).await
    }
    async fn open_hook(&self, slot: &HookSlot) -> StoreResult<HookRecord> {
        self.inner.open_hook(slot).await
    }
    async fn suspend_hook(
        &self,
        hook_id: &HookId,
        expires_at: Timestamp,
    ) -> StoreResult<SuspendHook> {
        self.inner.suspend_hook(hook_id, expires_at).await
    }
    async fn settle_hook(
        &self,
        hook_id: &HookId,
        decision: &HookDecision,
    ) -> StoreResult<HookDecision> {
        self.inner.settle_hook(hook_id, decision).await
    }
    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: &HookDecision,
        by: Option<&str>,
        now: Timestamp,
    ) -> StoreResult<ResolveHook> {
        self.inner
            .resolve_hook(plugin, hook_id, decision, by, now)
            .await
    }
    async fn expire_hooks(&self, now: Timestamp) -> StoreResult<Vec<RunId>> {
        self.inner.expire_hooks(now).await
    }
    async fn next_expiry(&self) -> StoreResult<Option<Timestamp>> {
        self.inner.next_expiry().await
    }
    async fn unfinished_runs(&self) -> StoreResult<Vec<Run>> {
        self.inner.unfinished_runs().await
    }
    fn watch_cursor(&self) -> watch::Receiver<Cursor> {
        self.inner.watch_cursor()
    }
    async fn read_events(
        &self,
        plugin: &str,
        filter: &EventFilter,
        after: Cursor,
        limit: u32,
    ) -> StoreResult<EventBatch> {
        self.inner.read_events(plugin, filter, after, limit).await
    }
    async fn open_subscription(
        &self,
        plugin: &str,
        name: &str,
        filter: &str,
        from: SubscribeFrom,
    ) -> StoreResult<OpenSubscription> {
        self.inner
            .open_subscription(plugin, name, filter, from)
            .await
    }
    async fn ack(&self, plugin: &str, name: &str, cursor: Cursor) -> StoreResult<()> {
        self.inner.ack(plugin, name, cursor).await
    }
    async fn delete_subscription(&self, plugin: &str, name: &str) -> StoreResult<()> {
        self.inner.delete_subscription(plugin, name).await
    }
    async fn upload_blob(
        &self,
        plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
        now: Timestamp,
    ) -> StoreResult<weftline::ports::UploadBlob> {
        self.inner.upload_blob(plugin, mime_type, data, now).await
    }
    async fn blob_metadata(
        &self,
        ids: &[weftline::types::BlobId],
    ) -> StoreResult<std::collections::HashMap<weftline::types::BlobId, weftline::types::BlobMeta>>
    {
        self.inner.blob_metadata(ids).await
    }
    async fn load_blobs(
        &self,
        ids: &[weftline::types::BlobId],
    ) -> StoreResult<std::collections::HashMap<weftline::types::BlobId, weftline::types::ToolImage>>
    {
        self.inner.load_blobs(ids).await
    }
    async fn tool_image_metadata(
        &self,
        run_id: &RunId,
        min_turn: u32,
    ) -> StoreResult<Vec<weftline::types::ToolImageMeta>> {
        self.inner.tool_image_metadata(run_id, min_turn).await
    }
    async fn load_selected_tool_images(
        &self,
        keys: &[(CallId, usize)],
    ) -> StoreResult<BTreeMap<CallId, Vec<weftline::types::ToolImage>>> {
        self.inner.load_selected_tool_images(keys).await
    }
}

#[tokio::test]
async fn caller_of_start_run_dropped_still_submits_committed_run() {
    with_timeout(async {
        let (_dir, real_store) = open_store().await;
        let delayed = Arc::new(DelayedCreateRunStore {
            inner: real_store.clone(),
            committed: Notify::new(),
            release: Notify::new(),
        });
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            delayed.clone(),
            FakeLlm::new(),
            FakeTools::new(Vec::new()),
            PassThroughHooks::new(delayed.clone()),
            sched.clone(),
        );

        let committed = delayed.committed.notified();
        let caller = {
            let engine = engine.clone();
            tokio::spawn(async move { engine.start_run(new_run_req("r1", Some("s1"), "hi")).await })
        };

        committed.await;
        // Abort/drop the caller task while `start_run` is awaiting.
        caller.abort();
        let _ = caller.await;

        // Release the store call; the detached internal task must still submit the run.
        delayed.release.notify_one();

        let submitted = wait_until(
            Duration::from_secs(5),
            "run submitted after caller drop",
            || async { sched.submitted().into_iter().next() },
        )
        .await;
        assert_eq!(submitted.status, RunStatus::Queued);
    })
    .await;
}

// ---------------------------------------------------------------------------
// 12. StaleState races & execute returns Suspended only if store says suspended
// ---------------------------------------------------------------------------

struct RaceCancelOnSuspendHooks {
    store: Arc<dyn Store>,
}

#[async_trait]
impl HookRunner for RaceCancelOnSuspendHooks {
    async fn model_before(
        &self,
        _state: &RunState,
        _turn_number: u32,
        _reason: weftline::types::ModelBeforeReason,
        _history: &[PastRun],
        _usage: Option<weftline::types::Usage>,
    ) -> StoreResult<weftline::ports::ModelBefore> {
        Ok(weftline::ports::ModelBefore::Proceed {
            replacement: None,
            replaced_any: false,
        })
    }

    fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
        let inj = state.injections.clone().unwrap_or_default();
        self.store.freeze_injections(&state.run.id, &inj).await?;
        let rec = self
            .store
            .open_hook(&HookSlot {
                run_id: state.run.id.clone(),
                call_id: None,
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::RunBefore,
                mode: HookMode::Gate,
            })
            .await?;
        self.store
            .suspend_hook(&rec.id, Utc::now() + ChronoDuration::minutes(5))
            .await?;
        // Simulate a concurrent cancel arriving before `run_before` returns `Suspended`.
        self.store
            .request_cancel(&state.run.session.plugin, &state.run.id)
            .await?;
        Ok(RunBefore::Suspended)
    }

    async fn tool_before(
        &self,
        _run: &Run,
        _call: &ToolCall,
        _tool: &QualifiedTool,
        arguments: JsonObject,
        _bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        Ok(ToolBefore::Proceed(arguments))
    }
}

#[tokio::test]
async fn stale_state_races_and_suspended_verified_against_store() {
    with_timeout(async {
        // 1. Concurrent cancel causes StaleState on record_reply -> engine reloads & finishes cancel.
        {
            let (_dir, store) = open_store().await;
            let llm = FakeLlm::new();
            let store_clone = store.clone();
            let run_id_slot = Arc::new(Mutex::new(None::<RunId>));
            let run_id_for_llm = run_id_slot.clone();
            llm.push_handler(move |_req, _on_text, _cancel| {
                let store = store_clone.clone();
                let rid = run_id_for_llm.lock().unwrap().clone().unwrap();
                Box::pin(async move {
                    // Move run to `cancelling` in DB WITHOUT firing the cancel token yet,
                    // so `record_reply` hits `StoreError::StaleState`.
                    store.request_cancel("discord", &rid).await.unwrap();
                    Ok(ChatReply {
                        text: Some("too late".to_owned()),
                        ..Default::default()
                    })
                })
            });

            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm,
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );
            let accepted = engine
                .start_run(new_run_req("r1", Some("s1"), "hi"))
                .await
                .unwrap();
            *run_id_slot.lock().unwrap() = Some(accepted.run_id.clone());
            let run = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run, CancellationToken::new()).await,
                RunExit::Finished
            );
            assert_eq!(
                engine
                    .get_run("discord", &accepted.run_id)
                    .await
                    .unwrap()
                    .status,
                RunStatus::Cancelled
            );
        }

        // 2. Hook returns Suspended after concurrent cancel moved DB to Cancelled -> execute returns Finished!
        {
            let (_dir, store) = open_store().await;
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                FakeLlm::new(),
                FakeTools::new(Vec::new()),
                Arc::new(RaceCancelOnSuspendHooks {
                    store: store.clone(),
                }),
                sched.clone(),
            );
            let accepted = engine
                .start_run(new_run_req("r1", Some("s1"), "hi"))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();
            let exit = engine.execute(run, CancellationToken::new()).await;
            assert_eq!(exit, RunExit::Finished);
            assert_eq!(
                engine
                    .get_run("discord", &accepted.run_id)
                    .await
                    .unwrap()
                    .status,
                RunStatus::Cancelled
            );
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// 13. Database errors: transient (recovers) and persistent (fails after 5)
// ---------------------------------------------------------------------------

struct FaultyDbStore {
    inner: Arc<dyn Store>,
    fail_loads: AtomicUsize,
    always_fail_loads: AtomicBool,
    /// Only `start_tool` fails; reads and other writes work.
    fail_start_tool: AtomicBool,
    /// `fail_run` fails as well: the database is gone completely.
    fail_fail_run: AtomicBool,
    /// Simulates the cancel API committing between `load_run` and
    /// the engine's check of the cancel token.
    cancel_on_running_load: Mutex<Option<CancellationToken>>,
}

#[async_trait]
impl Store for FaultyDbStore {
    async fn create_run(
        &self,
        new: NewRun,
        queue_max: usize,
        per_context: &[PerContextLimit],
        steer: Option<weftline::ports::SteerPolicy>,
    ) -> StoreResult<CreateRun> {
        self.inner
            .create_run(new, queue_max, per_context, steer)
            .await
    }
    async fn deliver_steered(
        &self,
        run_id: &RunId,
        turn: u32,
    ) -> StoreResult<Vec<weftline::types::SteeredMessage>> {
        self.inner.deliver_steered(run_id, turn).await
    }
    async fn request_cancel(&self, plugin: &str, run_id: &RunId) -> StoreResult<CancelRun> {
        self.inner.request_cancel(plugin, run_id).await
    }
    async fn get_run(&self, plugin: &str, run_id: &RunId) -> StoreResult<Option<RunView>> {
        self.inner.get_run(plugin, run_id).await
    }
    async fn reset_session(&self, session: &SessionKey) -> StoreResult<ResetSession> {
        self.inner.reset_session(session).await
    }
    async fn begin_run(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.begin_run(run_id).await
    }
    async fn load_run(&self, run_id: &RunId) -> StoreResult<RunState> {
        if self.always_fail_loads.load(Ordering::SeqCst) {
            return Err(StoreError::Database("disk full".into()));
        }
        if self
            .fail_loads
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(StoreError::Database("transient busy".into()));
        }
        let state = self.inner.load_run(run_id).await?;
        if state.run.status == RunStatus::Running {
            let token = self.cancel_on_running_load.lock().unwrap().take();
            if let Some(token) = token {
                let _ = self.inner.request_cancel("discord", run_id).await?;
                token.cancel();
            }
        }
        Ok(state)
    }
    async fn history(&self, run: &Run, limit: u32) -> StoreResult<Vec<PastRun>> {
        self.inner.history(run, limit).await
    }
    async fn session_replacement(
        &self,
        session: &SessionKey,
    ) -> StoreResult<Option<weftline::types::SessionReplacement>> {
        self.inner.session_replacement(session).await
    }
    async fn latest_session_usage(&self, run: &Run) -> StoreResult<Option<weftline::types::Usage>> {
        self.inner.latest_session_usage(run).await
    }
    async fn finish_model_before(
        &self,
        hook_id: &HookId,
        replacement: Option<&weftline::types::SessionReplacement>,
    ) -> StoreResult<()> {
        self.inner.finish_model_before(hook_id, replacement).await
    }
    async fn freeze_injections(&self, run_id: &RunId, injections: &Injections) -> StoreResult<()> {
        self.inner.freeze_injections(run_id, injections).await
    }
    async fn finish_before(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.finish_before(run_id).await
    }
    async fn record_reply(
        &self,
        run_id: &RunId,
        turn: u32,
        message_id: &MessageId,
        reply: &ChatReply,
    ) -> StoreResult<Turn> {
        self.inner
            .record_reply(run_id, turn, message_id, reply)
            .await
    }
    async fn freeze_arguments(
        &self,
        call_id: &CallId,
        arguments: &JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<JsonObject> {
        self.inner.freeze_arguments(call_id, arguments, bound).await
    }
    async fn start_tool(
        &self,
        call_id: &CallId,
        tool: &QualifiedTool,
        replay: Replay,
    ) -> StoreResult<()> {
        if self.fail_start_tool.load(Ordering::SeqCst) {
            return Err(StoreError::Database("disk full".into()));
        }
        self.inner.start_tool(call_id, tool, replay).await
    }
    async fn finish_tool(
        &self,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
    ) -> StoreResult<()> {
        self.inner.finish_tool(call_id, tool, result).await
    }
    async fn complete_run(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.complete_run(run_id).await
    }
    async fn fail_run(&self, run_id: &RunId, error: &RunError) -> StoreResult<()> {
        if self.fail_fail_run.load(Ordering::SeqCst) {
            return Err(StoreError::Database("disk full".into()));
        }
        self.inner.fail_run(run_id, error).await
    }
    async fn finish_cancel(&self, run_id: &RunId) -> StoreResult<()> {
        self.inner.finish_cancel(run_id).await
    }
    async fn open_hook(&self, slot: &HookSlot) -> StoreResult<HookRecord> {
        self.inner.open_hook(slot).await
    }
    async fn suspend_hook(
        &self,
        hook_id: &HookId,
        expires_at: Timestamp,
    ) -> StoreResult<SuspendHook> {
        self.inner.suspend_hook(hook_id, expires_at).await
    }
    async fn settle_hook(
        &self,
        hook_id: &HookId,
        decision: &HookDecision,
    ) -> StoreResult<HookDecision> {
        self.inner.settle_hook(hook_id, decision).await
    }
    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: &HookDecision,
        by: Option<&str>,
        now: Timestamp,
    ) -> StoreResult<ResolveHook> {
        self.inner
            .resolve_hook(plugin, hook_id, decision, by, now)
            .await
    }
    async fn expire_hooks(&self, now: Timestamp) -> StoreResult<Vec<RunId>> {
        self.inner.expire_hooks(now).await
    }
    async fn next_expiry(&self) -> StoreResult<Option<Timestamp>> {
        self.inner.next_expiry().await
    }
    async fn unfinished_runs(&self) -> StoreResult<Vec<Run>> {
        self.inner.unfinished_runs().await
    }
    fn watch_cursor(&self) -> watch::Receiver<Cursor> {
        self.inner.watch_cursor()
    }
    async fn read_events(
        &self,
        plugin: &str,
        filter: &EventFilter,
        after: Cursor,
        limit: u32,
    ) -> StoreResult<EventBatch> {
        self.inner.read_events(plugin, filter, after, limit).await
    }
    async fn open_subscription(
        &self,
        plugin: &str,
        name: &str,
        filter: &str,
        from: SubscribeFrom,
    ) -> StoreResult<OpenSubscription> {
        self.inner
            .open_subscription(plugin, name, filter, from)
            .await
    }
    async fn ack(&self, plugin: &str, name: &str, cursor: Cursor) -> StoreResult<()> {
        self.inner.ack(plugin, name, cursor).await
    }
    async fn delete_subscription(&self, plugin: &str, name: &str) -> StoreResult<()> {
        self.inner.delete_subscription(plugin, name).await
    }
    async fn upload_blob(
        &self,
        plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
        now: Timestamp,
    ) -> StoreResult<weftline::ports::UploadBlob> {
        self.inner.upload_blob(plugin, mime_type, data, now).await
    }
    async fn blob_metadata(
        &self,
        ids: &[weftline::types::BlobId],
    ) -> StoreResult<std::collections::HashMap<weftline::types::BlobId, weftline::types::BlobMeta>>
    {
        self.inner.blob_metadata(ids).await
    }
    async fn load_blobs(
        &self,
        ids: &[weftline::types::BlobId],
    ) -> StoreResult<std::collections::HashMap<weftline::types::BlobId, weftline::types::ToolImage>>
    {
        self.inner.load_blobs(ids).await
    }
    async fn tool_image_metadata(
        &self,
        run_id: &RunId,
        min_turn: u32,
    ) -> StoreResult<Vec<weftline::types::ToolImageMeta>> {
        self.inner.tool_image_metadata(run_id, min_turn).await
    }
    async fn load_selected_tool_images(
        &self,
        keys: &[(CallId, usize)],
    ) -> StoreResult<BTreeMap<CallId, Vec<weftline::types::ToolImage>>> {
        self.inner.load_selected_tool_images(keys).await
    }
}

#[tokio::test]
async fn database_errors_transient_and_persistent() {
    with_timeout(async {
        // 1. Transient errors (3 in a row) recover and complete.
        {
            let (_dir, real_store) = open_store().await;
            let faulty = Arc::new(FaultyDbStore {
                inner: real_store.clone(),
                fail_loads: AtomicUsize::new(3),
                always_fail_loads: AtomicBool::new(false),
                fail_start_tool: AtomicBool::new(false),
                fail_fail_run: AtomicBool::new(false),
                cancel_on_running_load: Mutex::new(None),
            });
            let llm = FakeLlm::new();
            llm.push_reply(ChatReply {
                text: Some("recovered".to_owned()),
                ..Default::default()
            });
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                faulty.clone(),
                llm,
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(faulty.clone()),
                sched.clone(),
            );
            let accepted = engine
                .start_run(new_run_req("r1", Some("s1"), "hi"))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run, CancellationToken::new()).await,
                RunExit::Finished
            );
            let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
            assert_eq!(view.status, RunStatus::Completed);
            assert_eq!(view.text.as_deref(), Some("recovered"));
        }

        // 2. Persistent errors (>= 5 in a row) fail the run with Internal and return Finished.
        {
            let (_dir, real_store) = open_store().await;
            let faulty = Arc::new(FaultyDbStore {
                inner: real_store.clone(),
                fail_loads: AtomicUsize::new(0),
                always_fail_loads: AtomicBool::new(false),
                fail_start_tool: AtomicBool::new(false),
                fail_fail_run: AtomicBool::new(false),
                cancel_on_running_load: Mutex::new(None),
            });
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                faulty.clone(),
                FakeLlm::new(),
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(faulty.clone()),
                sched.clone(),
            );
            let accepted = engine
                .start_run(new_run_req("r1", Some("s1"), "hi"))
                .await
                .unwrap();
            // Move to Running so fail_run(Internal) can succeed when load_run fails 5 times.
            real_store.begin_run(&accepted.run_id).await.unwrap();
            faulty.always_fail_loads.store(true, Ordering::SeqCst);

            let run = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run, CancellationToken::new()).await,
                RunExit::Finished
            );
            let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
            assert_eq!(view.status, RunStatus::Failed);
            assert_eq!(view.error.unwrap().code, FailureCode::Internal);
        }
    })
    .await;
}

fn faulty_store(inner: Arc<dyn Store>) -> Arc<FaultyDbStore> {
    Arc::new(FaultyDbStore {
        inner,
        fail_loads: AtomicUsize::new(0),
        always_fail_loads: AtomicBool::new(false),
        fail_start_tool: AtomicBool::new(false),
        fail_fail_run: AtomicBool::new(false),
        cancel_on_running_load: Mutex::new(None),
    })
}

#[tokio::test]
async fn write_that_keeps_failing_ends_the_run_although_reads_work() {
    with_timeout(async {
        let (_dir, real_store) = open_store().await;
        let faulty = faulty_store(real_store.clone());
        faulty.fail_start_tool.store(true, Ordering::SeqCst);
        let llm = FakeLlm::new();
        llm.push_reply(ChatReply {
            calls: vec![ModelToolCall {
                id: "p1".to_owned(),
                name: "srv__unsafe".to_owned(),
                arguments: "{}".to_owned(),
            }],
            ..Default::default()
        });
        let tools = FakeTools::new(FakeTools::default_specs());
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            faulty.clone(),
            llm,
            tools.clone(),
            PassThroughHooks::new(faulty.clone()),
            sched.clone(),
        );
        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "hi"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run, CancellationToken::new()).await,
            RunExit::Finished
        );
        let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
        assert_eq!(view.status, RunStatus::Failed);
        assert_eq!(view.error.unwrap().code, FailureCode::Internal);
        assert!(tools.calls().is_empty());
    })
    .await;
}

#[tokio::test]
async fn panic_in_a_run_leaves_it_failed() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let llm = FakeLlm::new();
        llm.push_reply(ChatReply {
            calls: vec![ModelToolCall {
                id: "p1".to_owned(),
                name: "srv__unsafe".to_owned(),
                arguments: "{}".to_owned(),
            }],
            ..Default::default()
        });
        let tools = FakeTools::new(FakeTools::default_specs());
        tools.set_handler(|_, _| async { panic!("bug") });
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            store.clone(),
            llm,
            tools,
            PassThroughHooks::new(store.clone()),
            sched.clone(),
        );
        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "hi"))
            .await
            .unwrap();
        let run = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run, CancellationToken::new()).await,
            RunExit::Finished
        );
        let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
        assert_eq!(view.status, RunStatus::Failed);
        assert_eq!(view.error.unwrap().code, FailureCode::Internal);
    })
    .await;
}

#[tokio::test]
async fn run_is_kept_until_its_outcome_can_be_stored() {
    with_timeout(async {
        let (_dir, real_store) = open_store().await;
        let faulty = faulty_store(real_store.clone());
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            default_settings(),
            faulty.clone(),
            FakeLlm::new(),
            FakeTools::new(Vec::new()),
            PassThroughHooks::new(faulty.clone()),
            sched.clone(),
        );
        let accepted = engine
            .start_run(new_run_req("r1", Some("s1"), "hi"))
            .await
            .unwrap();
        real_store.begin_run(&accepted.run_id).await.unwrap();
        faulty.always_fail_loads.store(true, Ordering::SeqCst);
        faulty.fail_fail_run.store(true, Ordering::SeqCst);

        let run = sched.take_submitted().pop().unwrap();
        let mut task = {
            let engine = engine.clone();
            tokio::spawn(async move { engine.execute(run, CancellationToken::new()).await })
        };
        // Five failures take 750 ms. Leaving then would free the session while
        // the store still says `running`.
        assert!(
            tokio::time::timeout(Duration::from_millis(1200), &mut task)
                .await
                .is_err()
        );
        faulty.fail_fail_run.store(false, Ordering::SeqCst);
        assert_eq!(task.await.unwrap(), RunExit::Finished);
        let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
        assert_eq!(view.status, RunStatus::Failed);
    })
    .await;
}

// ---------------------------------------------------------------------------
// 14. Missing agent / model and LLM unrecoverable error
// ---------------------------------------------------------------------------

#[tokio::test]
async fn missing_agent_or_model_and_llm_failure() {
    with_timeout(async {
        let (_dir, store) = open_store().await;

        // Missing agent
        let mut s_no_agent = default_settings();
        s_no_agent.agents.clear();
        let sched = FakeScheduler::new();
        let (engine, _) = build_engine(
            s_no_agent,
            store.clone(),
            FakeLlm::new(),
            FakeTools::new(Vec::new()),
            PassThroughHooks::new(store.clone()),
            sched.clone(),
        );
        let r1 = engine
            .start_run(new_run_req("r1", Some("s1"), "hi"))
            .await
            .unwrap();
        let run1 = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine.execute(run1, CancellationToken::new()).await,
            RunExit::Finished
        );
        let v1 = engine.get_run("discord", &r1.run_id).await.unwrap();
        assert_eq!(v1.status, RunStatus::Failed);
        assert_eq!(v1.error.as_ref().unwrap().code, FailureCode::Internal);
        assert!(v1.error.unwrap().message.contains("bot"));

        // Missing model
        let mut s_no_model = default_settings();
        s_no_model.models.clear();
        let (engine2, _) = build_engine(
            s_no_model,
            store.clone(),
            FakeLlm::new(),
            FakeTools::new(Vec::new()),
            PassThroughHooks::new(store.clone()),
            sched.clone(),
        );
        let r2 = engine2
            .start_run(new_run_req("r2", Some("s2"), "hi"))
            .await
            .unwrap();
        let run2 = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine2.execute(run2, CancellationToken::new()).await,
            RunExit::Finished
        );
        let v2 = engine2.get_run("discord", &r2.run_id).await.unwrap();
        assert_eq!(v2.status, RunStatus::Failed);
        assert_eq!(v2.error.as_ref().unwrap().code, FailureCode::Internal);
        assert!(v2.error.unwrap().message.contains("main"));

        // LLM unrecoverable error
        let llm = FakeLlm::new();
        llm.push_error(LlmError::Failed("500 upstream error".to_owned()));
        let (engine3, _) = build_engine(
            default_settings(),
            store.clone(),
            llm,
            FakeTools::new(Vec::new()),
            PassThroughHooks::new(store.clone()),
            sched.clone(),
        );
        let r3 = engine3
            .start_run(new_run_req("r3", Some("s3"), "hi"))
            .await
            .unwrap();
        let run3 = sched.take_submitted().pop().unwrap();
        assert_eq!(
            engine3.execute(run3, CancellationToken::new()).await,
            RunExit::Finished
        );
        let v3 = engine3.get_run("discord", &r3.run_id).await.unwrap();
        assert_eq!(v3.status, RunStatus::Failed);
        assert_eq!(v3.error.as_ref().unwrap().code, FailureCode::LlmError);
    })
    .await;
}

// ---------------------------------------------------------------------------
// 15. Interruption test: abort right after the Nth store call for every N
// ---------------------------------------------------------------------------

struct CountingAbortStore {
    inner: Arc<dyn Store>,
    count: AtomicUsize,
    abort_after: usize,
    hit_notify: Notify,
    hit: AtomicBool,
}

impl CountingAbortStore {
    fn new(inner: Arc<dyn Store>, abort_after: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            count: AtomicUsize::new(0),
            abort_after,
            hit_notify: Notify::new(),
            hit: AtomicBool::new(false),
        })
    }

    async fn after_call(&self) {
        let n = self.count.fetch_add(1, Ordering::SeqCst) + 1;
        if self.abort_after > 0 && n == self.abort_after {
            self.hit.store(true, Ordering::SeqCst);
            self.hit_notify.notify_one();
            // Park forever until the outer test aborts this execution task.
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl Store for CountingAbortStore {
    async fn create_run(
        &self,
        new: NewRun,
        queue_max: usize,
        per_context: &[PerContextLimit],
        steer: Option<weftline::ports::SteerPolicy>,
    ) -> StoreResult<CreateRun> {
        let r = self
            .inner
            .create_run(new, queue_max, per_context, steer)
            .await;
        self.after_call().await;
        r
    }
    async fn deliver_steered(
        &self,
        run_id: &RunId,
        turn: u32,
    ) -> StoreResult<Vec<weftline::types::SteeredMessage>> {
        let r = self.inner.deliver_steered(run_id, turn).await;
        self.after_call().await;
        r
    }
    async fn request_cancel(&self, plugin: &str, run_id: &RunId) -> StoreResult<CancelRun> {
        let r = self.inner.request_cancel(plugin, run_id).await;
        self.after_call().await;
        r
    }
    async fn get_run(&self, plugin: &str, run_id: &RunId) -> StoreResult<Option<RunView>> {
        let r = self.inner.get_run(plugin, run_id).await;
        self.after_call().await;
        r
    }
    async fn reset_session(&self, session: &SessionKey) -> StoreResult<ResetSession> {
        let r = self.inner.reset_session(session).await;
        self.after_call().await;
        r
    }
    async fn begin_run(&self, run_id: &RunId) -> StoreResult<()> {
        let r = self.inner.begin_run(run_id).await;
        self.after_call().await;
        r
    }
    async fn load_run(&self, run_id: &RunId) -> StoreResult<RunState> {
        let r = self.inner.load_run(run_id).await;
        self.after_call().await;
        r
    }
    async fn history(&self, run: &Run, limit: u32) -> StoreResult<Vec<PastRun>> {
        let r = self.inner.history(run, limit).await;
        self.after_call().await;
        r
    }
    async fn session_replacement(
        &self,
        session: &SessionKey,
    ) -> StoreResult<Option<weftline::types::SessionReplacement>> {
        let r = self.inner.session_replacement(session).await;
        self.after_call().await;
        r
    }
    async fn latest_session_usage(&self, run: &Run) -> StoreResult<Option<weftline::types::Usage>> {
        let r = self.inner.latest_session_usage(run).await;
        self.after_call().await;
        r
    }
    async fn finish_model_before(
        &self,
        hook_id: &HookId,
        replacement: Option<&weftline::types::SessionReplacement>,
    ) -> StoreResult<()> {
        let r = self.inner.finish_model_before(hook_id, replacement).await;
        self.after_call().await;
        r
    }
    async fn freeze_injections(&self, run_id: &RunId, injections: &Injections) -> StoreResult<()> {
        let r = self.inner.freeze_injections(run_id, injections).await;
        self.after_call().await;
        r
    }
    async fn finish_before(&self, run_id: &RunId) -> StoreResult<()> {
        let r = self.inner.finish_before(run_id).await;
        self.after_call().await;
        r
    }
    async fn record_reply(
        &self,
        run_id: &RunId,
        turn: u32,
        message_id: &MessageId,
        reply: &ChatReply,
    ) -> StoreResult<Turn> {
        let r = self
            .inner
            .record_reply(run_id, turn, message_id, reply)
            .await;
        self.after_call().await;
        r
    }
    async fn freeze_arguments(
        &self,
        call_id: &CallId,
        arguments: &JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<JsonObject> {
        let r = self.inner.freeze_arguments(call_id, arguments, bound).await;
        self.after_call().await;
        r
    }
    async fn start_tool(
        &self,
        call_id: &CallId,
        tool: &QualifiedTool,
        replay: Replay,
    ) -> StoreResult<()> {
        let r = self.inner.start_tool(call_id, tool, replay).await;
        self.after_call().await;
        r
    }
    async fn finish_tool(
        &self,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
    ) -> StoreResult<()> {
        let r = self.inner.finish_tool(call_id, tool, result).await;
        self.after_call().await;
        r
    }
    async fn complete_run(&self, run_id: &RunId) -> StoreResult<()> {
        let r = self.inner.complete_run(run_id).await;
        self.after_call().await;
        r
    }
    async fn fail_run(&self, run_id: &RunId, error: &RunError) -> StoreResult<()> {
        let r = self.inner.fail_run(run_id, error).await;
        self.after_call().await;
        r
    }
    async fn finish_cancel(&self, run_id: &RunId) -> StoreResult<()> {
        let r = self.inner.finish_cancel(run_id).await;
        self.after_call().await;
        r
    }
    async fn open_hook(&self, slot: &HookSlot) -> StoreResult<HookRecord> {
        let r = self.inner.open_hook(slot).await;
        self.after_call().await;
        r
    }
    async fn suspend_hook(
        &self,
        hook_id: &HookId,
        expires_at: Timestamp,
    ) -> StoreResult<SuspendHook> {
        let r = self.inner.suspend_hook(hook_id, expires_at).await;
        self.after_call().await;
        r
    }
    async fn settle_hook(
        &self,
        hook_id: &HookId,
        decision: &HookDecision,
    ) -> StoreResult<HookDecision> {
        let r = self.inner.settle_hook(hook_id, decision).await;
        self.after_call().await;
        r
    }
    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: &HookDecision,
        by: Option<&str>,
        now: Timestamp,
    ) -> StoreResult<ResolveHook> {
        let r = self
            .inner
            .resolve_hook(plugin, hook_id, decision, by, now)
            .await;
        self.after_call().await;
        r
    }
    async fn expire_hooks(&self, now: Timestamp) -> StoreResult<Vec<RunId>> {
        let r = self.inner.expire_hooks(now).await;
        self.after_call().await;
        r
    }
    async fn next_expiry(&self) -> StoreResult<Option<Timestamp>> {
        let r = self.inner.next_expiry().await;
        self.after_call().await;
        r
    }
    async fn unfinished_runs(&self) -> StoreResult<Vec<Run>> {
        self.inner.unfinished_runs().await
    }
    fn watch_cursor(&self) -> watch::Receiver<Cursor> {
        self.inner.watch_cursor()
    }
    async fn read_events(
        &self,
        plugin: &str,
        filter: &EventFilter,
        after: Cursor,
        limit: u32,
    ) -> StoreResult<EventBatch> {
        self.inner.read_events(plugin, filter, after, limit).await
    }
    async fn open_subscription(
        &self,
        plugin: &str,
        name: &str,
        filter: &str,
        from: SubscribeFrom,
    ) -> StoreResult<OpenSubscription> {
        self.inner
            .open_subscription(plugin, name, filter, from)
            .await
    }
    async fn ack(&self, plugin: &str, name: &str, cursor: Cursor) -> StoreResult<()> {
        self.inner.ack(plugin, name, cursor).await
    }
    async fn delete_subscription(&self, plugin: &str, name: &str) -> StoreResult<()> {
        self.inner.delete_subscription(plugin, name).await
    }
    async fn upload_blob(
        &self,
        plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
        now: Timestamp,
    ) -> StoreResult<weftline::ports::UploadBlob> {
        self.inner.upload_blob(plugin, mime_type, data, now).await
    }
    async fn blob_metadata(
        &self,
        ids: &[weftline::types::BlobId],
    ) -> StoreResult<std::collections::HashMap<weftline::types::BlobId, weftline::types::BlobMeta>>
    {
        self.inner.blob_metadata(ids).await
    }
    async fn load_blobs(
        &self,
        ids: &[weftline::types::BlobId],
    ) -> StoreResult<std::collections::HashMap<weftline::types::BlobId, weftline::types::ToolImage>>
    {
        self.inner.load_blobs(ids).await
    }
    async fn tool_image_metadata(
        &self,
        run_id: &RunId,
        min_turn: u32,
    ) -> StoreResult<Vec<weftline::types::ToolImageMeta>> {
        self.inner.tool_image_metadata(run_id, min_turn).await
    }
    async fn load_selected_tool_images(
        &self,
        keys: &[(CallId, usize)],
    ) -> StoreResult<BTreeMap<CallId, Vec<weftline::types::ToolImage>>> {
        self.inner.load_selected_tool_images(keys).await
    }
}

/// Deterministic LLM for the interruption test:
/// - If no tool results yet in messages, requests `srv__safe` and `srv__unsafe`.
/// - Once tool results are present, replies with final text.
struct DeterministicScenarioLlm;

#[async_trait]
impl LlmClient for DeterministicScenarioLlm {
    async fn chat(
        &self,
        request: ChatRequest,
        on_text: &(dyn for<'a> Fn(&'a str) + Send + Sync),
        _cancel: &CancellationToken,
    ) -> Result<ChatReply, LlmError> {
        let has_tool_results = request
            .messages
            .iter()
            .any(|m| matches!(m, ChatMessage::Tool { .. }));
        if !has_tool_results {
            Ok(ChatReply {
                text: None,
                reasoning: None,
                calls: vec![
                    ModelToolCall {
                        id: "p1".to_owned(),
                        name: "srv__safe".to_owned(),
                        arguments: r#"{"op":"read"}"#.to_owned(),
                    },
                    ModelToolCall {
                        id: "p2".to_owned(),
                        name: "srv__unsafe".to_owned(),
                        arguments: r#"{"op":"write"}"#.to_owned(),
                    },
                ],
                usage: None,
            })
        } else {
            on_text("scenario complete");
            Ok(ChatReply {
                text: Some("scenario complete".to_owned()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            })
        }
    }
}

/// Hook runner for the interruption test: requires approval (suspend) only for `srv.unsafe`.
struct ApprovalForUnsafeHooks {
    store: Arc<dyn Store>,
    expires_at: Timestamp,
    hook_ids: Arc<Mutex<Vec<HookId>>>,
}

#[async_trait]
impl HookRunner for ApprovalForUnsafeHooks {
    async fn model_before(
        &self,
        _state: &RunState,
        _turn_number: u32,
        _reason: weftline::types::ModelBeforeReason,
        _history: &[PastRun],
        _usage: Option<weftline::types::Usage>,
    ) -> StoreResult<weftline::ports::ModelBefore> {
        Ok(weftline::ports::ModelBefore::Proceed {
            replacement: None,
            replaced_any: false,
        })
    }

    fn read_hook(
        &self,
        _plugin: &str,
        _hook_id: &HookId,
        _after: Option<&str>,
        _max_message_bytes: usize,
    ) -> Result<weftline::types::HookReadPage, ApiError> {
        Err(ApiError::NotFound)
    }

    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
        let inj = state.injections.clone().unwrap_or_default();
        self.store.freeze_injections(&state.run.id, &inj).await?;
        self.store.finish_before(&state.run.id).await?;
        Ok(RunBefore::Proceed(inj))
    }

    async fn tool_before(
        &self,
        run: &Run,
        call: &ToolCall,
        tool: &QualifiedTool,
        arguments: JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        let frozen = self
            .store
            .freeze_arguments(&call.id, &arguments, bound)
            .await?;
        if tool == &qt("srv", "unsafe") {
            let slot = HookSlot {
                run_id: run.id.clone(),
                call_id: Some(call.id.clone()),
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::ToolBefore,
                mode: HookMode::Gate,
            };
            let rec = self.store.open_hook(&slot).await?;
            {
                let mut ids = self.hook_ids.lock().unwrap();
                if !ids.contains(&rec.id) {
                    ids.push(rec.id.clone());
                }
            }
            match rec.state {
                weftline::types::HookState::Resolved(HookDecision::Continue) => {}
                weftline::types::HookState::Resolved(HookDecision::Block { reason }) => {
                    return Ok(ToolBefore::Blocked { reason });
                }
                _ => match self.store.suspend_hook(&rec.id, self.expires_at).await? {
                    SuspendHook::Suspended => return Ok(ToolBefore::Suspended),
                    SuspendHook::AlreadyResolved(HookDecision::Continue) => {}
                    SuspendHook::AlreadyResolved(HookDecision::Block { reason }) => {
                        return Ok(ToolBefore::Blocked { reason });
                    }
                },
            }
        }
        Ok(ToolBefore::Proceed(frozen))
    }
}

async fn run_interruption_iteration(abort_after: usize) -> (usize, bool) {
    let (_dir, real_store) = open_store().await;
    let expires = Utc::now() + ChronoDuration::minutes(10);
    let hook_ids = Arc::new(Mutex::new(Vec::<HookId>::new()));
    let unsafe_count = Arc::new(AtomicUsize::new(0));
    let safe_count = Arc::new(AtomicUsize::new(0));

    let make_tools = |unsafe_count: Arc<AtomicUsize>, safe_count: Arc<AtomicUsize>| {
        let t = FakeTools::new(FakeTools::default_specs());
        t.set_handler(move |inv, _cancel| {
            let unsafe_count = unsafe_count.clone();
            let safe_count = safe_count.clone();
            async move {
                if inv.tool == qt("srv", "unsafe") {
                    unsafe_count.fetch_add(1, Ordering::SeqCst);
                    ToolResult {
                        outcome: ToolOutcome::Ok,
                        text: "wrote".to_owned(),
                        images: Vec::new(),
                    }
                } else {
                    safe_count.fetch_add(1, Ordering::SeqCst);
                    ToolResult {
                        outcome: ToolOutcome::Ok,
                        text: "read".to_owned(),
                        images: Vec::new(),
                    }
                }
            }
        });
        t
    };

    // Phase 1: run with CountingAbortStore until either abort_after is hit or scenario finishes.
    let counting_store = CountingAbortStore::new(real_store.clone(), abort_after);
    let sched1 = FakeScheduler::new();
    let hooks1 = Arc::new(ApprovalForUnsafeHooks {
        store: counting_store.clone(),
        expires_at: expires,
        hook_ids: hook_ids.clone(),
    });
    let (engine1, _) = build_engine(
        default_settings(),
        counting_store.clone(),
        Arc::new(DeterministicScenarioLlm),
        make_tools(unsafe_count.clone(), safe_count.clone()),
        hooks1,
        sched1.clone(),
    );

    let accepted = real_store
        .create_run(new_run_req("r1", Some("s1"), "run scenario"), 50, &[], None)
        .await
        .unwrap();
    let initial_run = match accepted {
        CreateRun::Created(r) => r,
        other => panic!("unexpected create_run: {other:?}"),
    };
    let run_id = initial_run.id.clone();

    // Drive phase 1 (including resolving approval if phase 1 reaches suspension before abort_after).
    let mut current_run = Some(initial_run);
    while let Some(run) = current_run.take() {
        let hit_notified = counting_store.hit_notify.notified();
        let mut exec_handle = {
            let engine1 = engine1.clone();
            tokio::spawn(async move { engine1.execute(run, CancellationToken::new()).await })
        };

        let exit = tokio::select! {
            biased;
            _ = hit_notified => {
                exec_handle.abort();
                let _ = exec_handle.await;
                break;
            }
            res = &mut exec_handle => res.unwrap(),
        };

        if exit == RunExit::Suspended {
            let hid = hook_ids.lock().unwrap().last().cloned().expect("hook id");
            let resolve_hit = counting_store.hit_notify.notified();
            let mut resolve_handle = {
                let engine1 = engine1.clone();
                tokio::spawn(async move {
                    engine1
                        .resolve_hook("approval", &hid, HookDecision::Continue, None)
                        .await
                })
            };
            tokio::select! {
                biased;
                _ = resolve_hit => {
                    resolve_handle.abort();
                    let _ = resolve_handle.await;
                    break;
                }
                res = &mut resolve_handle => {
                    res.unwrap().unwrap();
                }
            }
            current_run = sched1.take_submitted().pop();
        }
    }

    let total_calls = counting_store.count.load(Ordering::SeqCst);
    let was_aborted = counting_store.hit.load(Ordering::SeqCst);

    // Phase 2: build a brand-new Engine on the SAME SQLite database, recover, and finish!
    let sched2 = FakeScheduler::new();
    let hooks2 = Arc::new(ApprovalForUnsafeHooks {
        store: real_store.clone(),
        expires_at: expires,
        hook_ids: hook_ids.clone(),
    });
    let (engine2, _) = build_engine(
        default_settings(),
        real_store.clone(),
        Arc::new(DeterministicScenarioLlm),
        make_tools(unsafe_count.clone(), safe_count.clone()),
        hooks2,
        sched2.clone(),
    );

    engine2.recover().await.unwrap();

    loop {
        let runs = sched2.take_submitted();
        if runs.is_empty() {
            // Check if a suspended hook needs resolving (e.g., if aborted right after suspend_hook).
            let state = real_store.load_run(&run_id).await.unwrap();
            if state.run.status == RunStatus::Suspended {
                let hid = hook_ids.lock().unwrap().last().cloned().expect("hook id");
                engine2
                    .resolve_hook("approval", &hid, HookDecision::Continue, None)
                    .await
                    .unwrap();
                continue;
            }
            break;
        }
        for run in runs {
            if run.status == RunStatus::Suspended {
                let hid = hook_ids.lock().unwrap().last().cloned().expect("hook id");
                engine2
                    .resolve_hook("approval", &hid, HookDecision::Continue, None)
                    .await
                    .unwrap();
                continue;
            }
            let exit = engine2.execute(run, CancellationToken::new()).await;
            if exit == RunExit::Suspended {
                let hid = hook_ids.lock().unwrap().last().cloned().expect("hook id");
                engine2
                    .resolve_hook("approval", &hid, HookDecision::Continue, None)
                    .await
                    .unwrap();
            }
        }
    }

    // Assertions required for EVERY N:
    let final_state = real_store.load_run(&run_id).await.unwrap();
    assert_eq!(
        final_state.run.status,
        RunStatus::Completed,
        "abort_after={abort_after}: run did not complete"
    );
    assert!(
        unsafe_count.load(Ordering::SeqCst) <= 1,
        "abort_after={abort_after}: unsafe tool ran {} times (> 1)!",
        unsafe_count.load(Ordering::SeqCst)
    );

    // Every call has exactly one result.
    let mut all_call_ids = Vec::new();
    for turn in &final_state.turns {
        for call in &turn.calls {
            assert_eq!(
                call.status,
                ToolCallStatus::Done,
                "abort_after={abort_after}: call {} not done",
                call.id
            );
            assert!(
                call.result.is_some(),
                "abort_after={abort_after}: call {} missing result",
                call.id
            );
            all_call_ids.push(call.id.clone());
        }
    }
    assert_eq!(all_call_ids.len(), 2);

    // Exactly one terminal event and one tool.completed per call.
    let events = all_events_for_run(real_store.as_ref(), "discord", &run_id).await;
    let terminal_events: Vec<&Event> = events
        .iter()
        .filter(|e| {
            matches!(
                e.kind,
                EventType::RunCompleted | EventType::RunFailed | EventType::RunCancelled
            )
        })
        .collect();
    assert_eq!(
        terminal_events.len(),
        1,
        "abort_after={abort_after}: expected 1 terminal event, got {}",
        terminal_events.len()
    );
    assert_eq!(terminal_events[0].kind, EventType::RunCompleted);

    let tool_completed_events: Vec<&Event> = events
        .iter()
        .filter(|e| e.kind == EventType::ToolCompleted)
        .collect();
    assert_eq!(
        tool_completed_events.len(),
        all_call_ids.len(),
        "abort_after={abort_after}: expected {} tool.completed events, got {}",
        all_call_ids.len(),
        tool_completed_events.len()
    );

    (total_calls, was_aborted)
}

#[tokio::test]
async fn interruption_abort_after_every_nth_store_call() {
    with_timeout(async {
        // First run with abort_after = 0 to learn total number of store calls in the scenario.
        let (baseline_calls, was_aborted) = run_interruption_iteration(0).await;
        assert!(!was_aborted);
        assert!(
            baseline_calls >= 10,
            "expected substantial store call count, got {baseline_calls}"
        );

        // Now abort immediately after the Nth store call for every N in 1..=baseline_calls + 1.
        for n in 1..=(baseline_calls + 1) {
            let (_, aborted) = run_interruption_iteration(n).await;
            if n <= baseline_calls {
                assert!(aborted, "expected abort at store call {n}/{baseline_calls}");
            }
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// Races and configuration changes between two steps of a run
// ---------------------------------------------------------------------------

mod between_steps {
    use super::*;
    use weftline::hooks::Hooks;
    use weftline::ports::{HookCallError, PluginLink};
    use weftline::settings::{HookSettings, OnFailure};
    use weftline::types::{ContextValue, HookCall, HookReply};

    fn gate_hook() -> HookSettings {
        HookSettings {
            plugin: "approval".to_owned(),
            point: HookPoint::ToolBefore,
            mode: HookMode::Gate,
            match_tools: None,
            timeout: Duration::from_secs(5),
            on_failure: OnFailure::Block,
            max_added_bytes: 32 * 1024,
        }
    }

    fn set_bound_value(settings: &mut Settings, value: &str) {
        settings
            .agents
            .get_mut("bot")
            .unwrap()
            .tools
            .get_mut(&qt("srv", "bound"))
            .unwrap()
            .bind = BTreeMap::from([(
            "user_id".to_owned(),
            Bind::Value(ContextValue::Text(value.to_owned())),
        )]);
    }

    struct RecordingSuspendLink {
        seen: Arc<Mutex<Option<(HookId, JsonObject)>>>,
        expires_at: Timestamp,
    }

    #[async_trait]
    impl PluginLink for RecordingSuspendLink {
        async fn call_hook(
            &self,
            _plugin: &str,
            call: HookCall,
            _timeout: Duration,
        ) -> Result<HookReply, HookCallError> {
            let bound = call
                .data
                .get("bound")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            *self.seen.lock().unwrap() = Some((call.hook_id.clone(), bound));
            Ok(HookReply::Suspend {
                expires_at: self.expires_at,
            })
        }
    }

    #[tokio::test]
    async fn bind_change_after_gate_approval_does_not_execute() {
        with_timeout(async {
            let (_dir, store) = open_store().await;

            let mut settings1 = default_settings();
            settings1.agents.get_mut("bot").unwrap().hooks = vec![gate_hook()];
            set_bound_value(&mut settings1, "old");
            let seen1: Arc<Mutex<Option<(HookId, JsonObject)>>> = Arc::new(Mutex::new(None));
            let link1 = Arc::new(RecordingSuspendLink {
                seen: Arc::clone(&seen1),
                expires_at: Utc::now() + ChronoDuration::minutes(30),
            });
            let hooks1 = Arc::new(Hooks::new(
                Arc::new(settings1.clone()),
                store.clone(),
                link1,
            ));
            let tools1 = FakeTools::new(FakeTools::default_specs());
            *tools1.bound_fn.lock().unwrap() = Box::new(|_agent, _tool, _run| {
                Ok(JsonObject::from_iter([(
                    "user_id".to_owned(),
                    Value::String("old".to_owned()),
                )]))
            });
            let llm1 = FakeLlm::new();
            llm1.push_reply(ChatReply {
                calls: vec![ModelToolCall {
                    id: "p1".to_owned(),
                    name: "srv__bound".to_owned(),
                    arguments: "{}".to_owned(),
                }],
                ..Default::default()
            });
            let sched1 = FakeScheduler::new();
            let (engine1, _) = build_engine(
                settings1,
                store.clone(),
                llm1,
                tools1,
                hooks1,
                sched1.clone(),
            );

            let accepted = engine1
                .start_run(new_run_req("bind-1", Some("s-bind"), "go"))
                .await
                .unwrap();
            let run = sched1.take_submitted().pop().unwrap();
            assert_eq!(
                engine1.execute(run, CancellationToken::new()).await,
                RunExit::Suspended
            );

            let (hook_id, approved_bound) = seen1.lock().unwrap().clone().expect("gate ran");
            assert_eq!(
                approved_bound.get("user_id"),
                Some(&Value::String("old".to_owned()))
            );

            let resolved = store
                .resolve_hook(
                    "approval",
                    &hook_id,
                    &HookDecision::Continue,
                    None,
                    Utc::now(),
                )
                .await
                .unwrap();
            assert!(matches!(resolved, ResolveHook::Resuming(_)));

            let mut settings2 = default_settings();
            settings2.agents.get_mut("bot").unwrap().hooks = vec![gate_hook()];
            set_bound_value(&mut settings2, "new");
            let seen2: Arc<Mutex<Option<(HookId, JsonObject)>>> = Arc::new(Mutex::new(None));
            let link2 = Arc::new(RecordingSuspendLink {
                seen: Arc::clone(&seen2),
                expires_at: Utc::now() + ChronoDuration::minutes(30),
            });
            let hooks2 = Arc::new(Hooks::new(
                Arc::new(settings2.clone()),
                store.clone(),
                link2,
            ));
            let tools2 = FakeTools::new(FakeTools::default_specs());
            *tools2.bound_fn.lock().unwrap() = Box::new(|_agent, _tool, _run| {
                Ok(JsonObject::from_iter([(
                    "user_id".to_owned(),
                    Value::String("new".to_owned()),
                )]))
            });
            let llm2 = FakeLlm::new();
            llm2.push_reply(ChatReply {
                text: Some("done".to_owned()),
                ..Default::default()
            });
            let sched2 = FakeScheduler::new();
            let (engine2, _) = build_engine(
                settings2,
                store.clone(),
                llm2,
                tools2.clone(),
                hooks2,
                sched2.clone(),
            );

            engine2.recover().await.unwrap();
            let resumed = sched2.take_submitted().pop().unwrap();
            assert_eq!(resumed.status, RunStatus::Resuming);
            assert_eq!(
                engine2.execute(resumed, CancellationToken::new()).await,
                RunExit::Finished
            );

            assert!(
                seen2.lock().unwrap().is_none(),
                "the resolved gate must not be asked again"
            );
            assert!(tools2.calls().is_empty(), "the gate approved other values");
            let state = store.load_run(&accepted.run_id).await.unwrap();
            let result = state.turns[0].calls[0].result.as_ref().unwrap();
            assert_eq!(result.outcome, ToolOutcome::Error);
            assert_eq!(state.run.status, RunStatus::Completed);
        })
        .await;
    }

    #[tokio::test]
    async fn replay_change_after_start_does_not_resend_an_unsafe_call() {
        with_timeout(async {
            let (_dir, store) = open_store().await;
            let settings1 = default_settings(); // srv.unsafe is replay=unsafe
            let entered = Arc::new(Notify::new());
            let tools1 = FakeTools::new(FakeTools::default_specs());
            {
                let entered = Arc::clone(&entered);
                tools1.set_handler(move |_inv, _cancel| {
                    let entered = Arc::clone(&entered);
                    async move {
                        entered.notify_one();
                        std::future::pending::<ToolResult>().await
                    }
                });
            }
            let llm1 = FakeLlm::new();
            llm1.push_reply(ChatReply {
                calls: vec![ModelToolCall {
                    id: "p1".to_owned(),
                    name: "srv__unsafe".to_owned(),
                    arguments: "{}".to_owned(),
                }],
                ..Default::default()
            });
            let sched1 = FakeScheduler::new();
            let (engine1, _) = build_engine(
                settings1,
                store.clone(),
                llm1,
                tools1.clone(),
                PassThroughHooks::new(store.clone()),
                sched1.clone(),
            );
            let accepted = engine1
                .start_run(new_run_req("replay-1", Some("s-replay"), "go"))
                .await
                .unwrap();
            let run = sched1.take_submitted().pop().unwrap();
            let token = CancellationToken::new();
            let handle = {
                let engine1 = engine1.clone();
                let token = token.clone();
                tokio::spawn(async move { engine1.execute(run, token).await })
            };
            entered.notified().await;
            handle.abort();
            let _ = handle.await;

            assert_eq!(tools1.calls().len(), 1, "first send must have happened");
            let state = store.load_run(&accepted.run_id).await.unwrap();
            let call = &state.turns[0].calls[0];
            assert_eq!(call.status, ToolCallStatus::Started);
            let first_call_id = call.id.clone();

            let mut settings2 = default_settings();
            settings2
                .agents
                .get_mut("bot")
                .unwrap()
                .tools
                .get_mut(&qt("srv", "unsafe"))
                .unwrap()
                .replay = Replay::Safe;
            let tools2 = FakeTools::new(FakeTools::default_specs());
            let llm2 = FakeLlm::new();
            llm2.push_reply(ChatReply {
                text: Some("done".to_owned()),
                ..Default::default()
            });
            let sched2 = FakeScheduler::new();
            let (engine2, _) = build_engine(
                settings2,
                store.clone(),
                llm2,
                tools2.clone(),
                PassThroughHooks::new(store.clone()),
                sched2.clone(),
            );
            engine2.recover().await.unwrap();
            let run2 = sched2.take_submitted().pop().unwrap();
            assert_eq!(
                engine2.execute(run2, CancellationToken::new()).await,
                RunExit::Finished
            );
            assert!(
                tools2.calls().is_empty(),
                "call {first_call_id} was already sent while it was replay: unsafe"
            );
            let state = store.load_run(&accepted.run_id).await.unwrap();
            let result = state.turns[0].calls[0].result.as_ref().unwrap();
            assert_eq!(result.outcome, ToolOutcome::Unknown);
        })
        .await;
    }

    struct SuspendThenPanicHooks {
        store: Arc<dyn Store>,
        expires_at: Timestamp,
    }

    #[async_trait]
    impl HookRunner for SuspendThenPanicHooks {
        async fn model_before(
            &self,
            _state: &RunState,
            _turn_number: u32,
            _reason: weftline::types::ModelBeforeReason,
            _history: &[PastRun],
            _usage: Option<weftline::types::Usage>,
        ) -> StoreResult<weftline::ports::ModelBefore> {
            Ok(weftline::ports::ModelBefore::Proceed {
                replacement: None,
                replaced_any: false,
            })
        }

        fn read_hook(
            &self,
            _plugin: &str,
            _hook_id: &HookId,
            _after: Option<&str>,
            _max_message_bytes: usize,
        ) -> Result<weftline::types::HookReadPage, ApiError> {
            Err(ApiError::NotFound)
        }

        async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
            let injections = state.injections.clone().unwrap_or_default();
            self.store
                .freeze_injections(&state.run.id, &injections)
                .await?;
            self.store.finish_before(&state.run.id).await?;
            Ok(RunBefore::Proceed(injections))
        }

        async fn tool_before(
            &self,
            run: &Run,
            call: &ToolCall,
            _tool: &QualifiedTool,
            arguments: JsonObject,
            bound: &JsonObject,
        ) -> StoreResult<ToolBefore> {
            let frozen = self
                .store
                .freeze_arguments(&call.id, &arguments, bound)
                .await?;
            let slot = HookSlot {
                run_id: run.id.clone(),
                call_id: Some(call.id.clone()),
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::ToolBefore,
                mode: HookMode::Gate,
            };
            let record = self.store.open_hook(&slot).await?;
            match self.store.suspend_hook(&record.id, self.expires_at).await? {
                SuspendHook::Suspended => {
                    panic!("panic after the run was durably suspended")
                }
                SuspendHook::AlreadyResolved(HookDecision::Continue) => {
                    Ok(ToolBefore::Proceed(frozen))
                }
                SuspendHook::AlreadyResolved(HookDecision::Block { reason }) => {
                    Ok(ToolBefore::Blocked { reason })
                }
            }
        }
    }

    #[tokio::test]
    async fn panic_after_suspension_keeps_the_run_suspended() {
        with_timeout(async {
            let (_dir, store) = open_store().await;
            let llm = FakeLlm::new();
            llm.push_reply(ChatReply {
                calls: vec![ModelToolCall {
                    id: "p1".to_owned(),
                    name: "srv__unsafe".to_owned(),
                    arguments: "{}".to_owned(),
                }],
                ..Default::default()
            });
            let hooks = Arc::new(SuspendThenPanicHooks {
                store: store.clone(),
                expires_at: Utc::now() + ChronoDuration::minutes(30),
            });
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm,
                FakeTools::new(FakeTools::default_specs()),
                hooks,
                sched.clone(),
            );
            let accepted = engine
                .start_run(new_run_req("panic-1", Some("s-panic"), "go"))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();
            let exit = engine.execute(run, CancellationToken::new()).await;

            let view = engine.get_run("discord", &accepted.run_id).await.unwrap();
            assert_eq!(view.status, RunStatus::Suspended, "precondition");
            let events = all_events_for_run(store.as_ref(), "discord", &accepted.run_id).await;
            assert!(
                events.iter().all(|event| !matches!(
                    event.kind,
                    EventType::RunCompleted | EventType::RunFailed | EventType::RunCancelled
                )),
                "precondition: no terminal event was written"
            );
            assert_eq!(
                exit,
                RunExit::Suspended,
                "execute returned {exit:?} while the store still says the run is suspended; the scheduler frees the session and forgets the run"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn resolved_hook_is_submitted_after_transient_read_errors() {
        with_timeout(async {
            let (_dir, store) = open_store().await;
            let created = store
                .create_run(new_run_req("lost-1", Some("s-lost"), "go"), 50, &[], None)
                .await
                .unwrap();
            let run = match created {
                CreateRun::Created(run) => run,
                other => panic!("unexpected create_run: {other:?}"),
            };
            store.begin_run(&run.id).await.unwrap();
            store
                .freeze_injections(&run.id, &Injections::default())
                .await
                .unwrap();
            store.finish_before(&run.id).await.unwrap();
            let reply = ChatReply {
                calls: vec![ModelToolCall {
                    id: "p1".to_owned(),
                    name: "srv__unsafe".to_owned(),
                    arguments: "{}".to_owned(),
                }],
                ..Default::default()
            };
            let turn = store
                .record_reply(&run.id, 1, &MessageId::generate(), &reply)
                .await
                .unwrap();
            let call = &turn.calls[0];
            store
                .freeze_arguments(&call.id, &JsonObject::new(), &JsonObject::new())
                .await
                .unwrap();
            let slot = HookSlot {
                run_id: run.id.clone(),
                call_id: Some(call.id.clone()),
                turn_number: None,
                reason: None,
                plugin: "approval".to_owned(),
                point: HookPoint::ToolBefore,
                mode: HookMode::Gate,
            };
            let hook = store.open_hook(&slot).await.unwrap();
            assert!(matches!(
                store
                    .suspend_hook(&hook.id, Utc::now() + ChronoDuration::minutes(30))
                    .await
                    .unwrap(),
                SuspendHook::Suspended
            ));

            let faulty = faulty_store(store.clone());
            faulty.fail_loads.store(5, Ordering::SeqCst);
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                faulty.clone(),
                FakeLlm::new(),
                FakeTools::new(FakeTools::default_specs()),
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );

            engine
                .resolve_hook("approval", &hook.id, HookDecision::Continue, None)
                .await
                .unwrap();
            let view = engine.get_run("discord", &run.id).await.unwrap();
            assert_eq!(view.status, RunStatus::Resuming, "precondition");
            assert!(store.next_expiry().await.unwrap().is_none());
            assert_eq!(
                sched.submitted().len(),
                1,
                "the resolved run stays `resuming` in the database and no scheduler entry exists; only a restart can recover it"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn cancel_committed_during_load_still_ends_the_run() {
        with_timeout(async {
            let (_dir, store) = open_store().await;
            let created = store
                .create_run(
                    new_run_req("cancel-1", Some("s-cancel"), "go"),
                    50,
                    &[],
                    None,
                )
                .await
                .unwrap();
            let run = match created {
                CreateRun::Created(run) => run,
                other => panic!("unexpected create_run: {other:?}"),
            };
            store.begin_run(&run.id).await.unwrap();
            store
                .freeze_injections(&run.id, &Injections::default())
                .await
                .unwrap();
            store.finish_before(&run.id).await.unwrap();

            let token = CancellationToken::new();
            let faulty = faulty_store(store.clone());
            *faulty.cancel_on_running_load.lock().unwrap() = Some(token.clone());
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                faulty.clone(),
                FakeLlm::new(),
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );
            let exit = engine.execute(run.clone(), token).await;
            assert_eq!(exit, RunExit::Finished);

            let view = engine.get_run("discord", &run.id).await.unwrap();
            assert_eq!(view.status, RunStatus::Cancelled);
            let events = all_events_for_run(store.as_ref(), "discord", &run.id).await;
            assert_eq!(events.last().unwrap().kind, EventType::RunCancelled);
        })
        .await;
    }

    struct StrictNameLlm {
        requests: Mutex<usize>,
    }

    fn valid_function_name(name: &str) -> bool {
        !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    }

    #[async_trait]
    impl LlmClient for StrictNameLlm {
        async fn chat(
            &self,
            request: ChatRequest,
            on_text: &(dyn for<'a> Fn(&'a str) + Send + Sync),
            _cancel: &CancellationToken,
        ) -> Result<ChatReply, LlmError> {
            for message in &request.messages {
                if let ChatMessage::Assistant { calls, .. } = message
                    && let Some(call) = calls.iter().find(|call| {
                        !valid_function_name(&call.name)
                            || serde_json::from_str::<JsonObject>(&call.arguments).is_err()
                    })
                {
                    return Err(LlmError::Failed(format!(
                        "strict endpoint rejected function name {:?}",
                        call.name
                    )));
                }
            }
            let mut requests = self.requests.lock().unwrap();
            *requests += 1;
            if *requests == 1 {
                Ok(ChatReply {
                    calls: vec![ModelToolCall {
                        id: "provider".to_owned(),
                        name: String::new(),
                        arguments: "{\"cut".to_owned(),
                    }],
                    ..Default::default()
                })
            } else {
                on_text("done");
                Ok(ChatReply {
                    text: Some("done".to_owned()),
                    ..Default::default()
                })
            }
        }
    }

    #[tokio::test]
    async fn malformed_tool_call_does_not_poison_the_history() {
        with_timeout(async {
            let (_dir, store) = open_store().await;
            let llm = Arc::new(StrictNameLlm {
                requests: Mutex::new(0),
            });
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm,
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );

            let first = engine
                .start_run(new_run_req("name-1", Some("s-name"), "one"))
                .await
                .unwrap();
            let first_run = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(first_run, CancellationToken::new()).await,
                RunExit::Finished
            );
            let first_view = engine.get_run("discord", &first.run_id).await.unwrap();
            assert_eq!(first_view.status, RunStatus::Completed);

            let second = engine
                .start_run(new_run_req("name-2", Some("s-name"), "two"))
                .await
                .unwrap();
            let second_run = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(second_run, CancellationToken::new()).await,
                RunExit::Finished
            );
            let second_view = engine.get_run("discord", &second.run_id).await.unwrap();
            assert_eq!(second_view.status, RunStatus::Completed, "{second_view:?}");
        })
        .await;
    }

    #[tokio::test]
    async fn repeated_request_starts_a_run_that_never_reached_the_scheduler() {
        with_timeout(async {
            let (_dir, store) = open_store().await;
            let request = new_run_req("dup-1", Some("s-dup"), "go");
            // Committed, but the caller got an error and nothing was submitted.
            let CreateRun::Created(run) = store
                .create_run(request.clone(), 50, &[], None)
                .await
                .unwrap()
            else {
                panic!("created");
            };
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                FakeLlm::new(),
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );
            let accepted = engine.start_run(request).await.unwrap();
            assert!(accepted.duplicate);
            assert_eq!(sched.take_submitted().pop().unwrap().id, run.id);
        })
        .await;
    }

    #[tokio::test]
    async fn model_completed_order_usage_tool_only_and_none_for_failed_or_retried() {
        use serde_json::json;
        use weftline::types::Usage;

        with_timeout(async {
            let (_dir, store) = open_store().await;
            let llm = FakeLlm::new();

            // Run 1: seed history first so ContextTooLong triggers a retry on Run 2.
            llm.push_reply(ChatReply {
                text: Some("seeded".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: Some(Usage {
                    prompt_tokens: Some(10),
                    completion_tokens: Some(2),
                    cached_tokens: None,
                    reasoning_tokens: None,
                }),
            });

            // Run 2, turn 1: first attempt hits ContextTooLong (retried -> NO model.completed),
            // retry succeeds with tool-call-only reply + full usage.
            let t1_usage = Usage {
                prompt_tokens: Some(120),
                completion_tokens: Some(15),
                cached_tokens: Some(40),
                reasoning_tokens: Some(0),
            };
            llm.push_error(LlmError::ContextTooLong("too long".into()));
            llm.push_reply(ChatReply {
                text: None,
                reasoning: None,
                calls: vec![ModelToolCall {
                    id: "c1".into(),
                    name: "srv__safe".into(),
                    arguments: r#"{"item":"blue"}"#.into(),
                }],
                usage: Some(t1_usage),
            });
            // Run 2, turn 2: text reply with null usage.
            llm.push_reply(ChatReply {
                text: Some("finished".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });

            // Run 3: model call fails permanently -> zero model.completed events.
            llm.push_error(LlmError::Failed("upstream 500".into()));

            let tools = FakeTools::new(FakeTools::default_specs());
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm.clone(),
                tools,
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );

            // Execute Run 1.
            let r1 = engine
                .start_run(new_run_req("mc-1", Some("s-mc"), "seed"))
                .await
                .unwrap();
            let run1 = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run1, CancellationToken::new()).await,
                RunExit::Finished
            );

            // Execute Run 2.
            let r2 = engine
                .start_run(new_run_req("mc-2", Some("s-mc"), "play blue"))
                .await
                .unwrap();
            let run2 = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run2, CancellationToken::new()).await,
                RunExit::Finished
            );

            let r2_events = all_events_for_run(store.as_ref(), "discord", &r2.run_id).await;
            let r2_kinds: Vec<EventType> = r2_events.iter().map(|e| e.kind).collect();
            assert_eq!(
                r2_kinds,
                vec![
                    EventType::RunQueued,
                    EventType::RunStarted,
                    EventType::ModelCompleted,
                    EventType::ToolStarted,
                    EventType::ToolCompleted,
                    EventType::ModelCompleted,
                    EventType::MessageCompleted,
                    EventType::RunCompleted,
                ]
            );
            assert_eq!(r2_events[2].data["turn"], json!(1));
            assert_eq!(
                r2_events[2].data["usage"],
                json!({
                    "prompt_tokens": 120,
                    "completion_tokens": 15,
                    "cached_tokens": 40,
                    "reasoning_tokens": 0,
                })
            );
            assert_eq!(r2_events[5].data["turn"], json!(2));
            assert_eq!(r2_events[5].data["usage"], Value::Null);
            assert_eq!(
                r2_events[5].data["message_id"],
                r2_events[6].data["message_id"]
            );

            // Stored turns carry the same usage.
            let r2_state = store.load_run(&r2.run_id).await.unwrap();
            assert_eq!(r2_state.turns.len(), 2);
            assert_eq!(r2_state.turns[0].usage, Some(t1_usage));
            assert_eq!(r2_state.turns[1].usage, None);

            // Execute Run 3 (permanent LLM failure).
            let r3 = engine
                .start_run(new_run_req("mc-3", Some("s-mc"), "fail"))
                .await
                .unwrap();
            let run3 = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run3, CancellationToken::new()).await,
                RunExit::Finished
            );
            let r3_events = all_events_for_run(store.as_ref(), "discord", &r3.run_id).await;
            let r3_kinds: Vec<EventType> = r3_events.iter().map(|e| e.kind).collect();
            assert_eq!(
                r3_kinds,
                vec![
                    EventType::RunQueued,
                    EventType::RunStarted,
                    EventType::RunFailed,
                ]
            );
            let _ = r1;
        })
        .await;
    }

    #[tokio::test]
    async fn model_before_replacements_exact_messages_persistence_reset_and_isolation() {
        use std::sync::Mutex as StdMutex;
        use weftline::hooks::Hooks;
        use weftline::ports::{HookCallError, PluginLink};
        use weftline::settings::{HookSettings, OnFailure, PluginSettings, Secret};
        use weftline::types::{ChatMessage, HookCall, HookReply, ToolImage, Usage};

        struct ScriptedModelBeforeLink {
            handler: StdMutex<Box<dyn FnMut(HookCall) -> HookReply + Send>>,
            calls: StdMutex<Vec<HookCall>>,
        }
        impl ScriptedModelBeforeLink {
            fn new(f: impl FnMut(HookCall) -> HookReply + Send + 'static) -> Arc<Self> {
                Arc::new(Self {
                    handler: StdMutex::new(Box::new(f)),
                    calls: StdMutex::new(Vec::new()),
                })
            }
            fn calls(&self) -> Vec<HookCall> {
                self.calls.lock().unwrap().clone()
            }
        }
        #[async_trait]
        impl PluginLink for ScriptedModelBeforeLink {
            async fn call_hook(
                &self,
                _plugin: &str,
                call: HookCall,
                _timeout: Duration,
            ) -> Result<HookReply, HookCallError> {
                self.calls.lock().unwrap().push(call.clone());
                let mut f = self.handler.lock().unwrap();
                Ok(f(call))
            }
        }

        with_timeout(async {
            let (dir, store) = open_store().await;
            let db_path = dir.path().join("weftline.db");

            let mut settings = default_settings();
            settings.models.get_mut("main").unwrap().vision = true;
            settings.plugins.insert(
                "compactor".into(),
                PluginSettings {
                    token: Secret::new("tok-compactor-1234"),
                    can_trigger: false,
                    can_subscribe: false,
                    hooks: [HookPoint::ModelBefore].into_iter().collect(),
                    agents: Default::default(),
                    observe: Default::default(),
                    context: Default::default(),
                },
            );
            settings
                .agents
                .get_mut("bot")
                .unwrap()
                .hooks
                .push(HookSettings {
                    plugin: "compactor".into(),
                    point: HookPoint::ModelBefore,
                    mode: HookMode::Mutate,
                    match_tools: None,
                    timeout: Duration::from_secs(5),
                    on_failure: OnFailure::Block,
                    max_added_bytes: 32 * 1024,
                });
            let settings = Arc::new(settings);

            let llm = FakeLlm::new();
            // Run 1: turn 1 calls tool, turn 2 answers "r1-final".
            llm.push_reply(ChatReply {
                text: Some("r1-t1".into()),
                reasoning: None,
                calls: vec![ModelToolCall {
                    id: "c1".into(),
                    name: "srv__safe".into(),
                    arguments: r#"{"item":"a"}"#.into(),
                }],
                usage: Some(Usage {
                    prompt_tokens: Some(10),
                    completion_tokens: Some(5),
                    cached_tokens: None,
                    reasoning_tokens: None,
                }),
            });
            llm.push_reply(ChatReply {
                text: Some("r1-final".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: Some(Usage {
                    prompt_tokens: Some(20),
                    completion_tokens: Some(6),
                    cached_tokens: None,
                    reasoning_tokens: None,
                }),
            });

            // Run 2: turn 1 calls tool (returning an image), turn 2 calls tool, turn 3 finishes.
            llm.push_reply(ChatReply {
                text: Some("r2-t1".into()),
                reasoning: None,
                calls: vec![ModelToolCall {
                    id: "c2".into(),
                    name: "srv__safe".into(),
                    arguments: r#"{"item":"img"}"#.into(),
                }],
                usage: None,
            });
            llm.push_reply(ChatReply {
                text: Some("r2-t2".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });

            // Run 3 (after store reopen): single reply.
            llm.push_reply(ChatReply {
                text: Some("r3-final".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });

            // Run 4 (other session): single reply.
            llm.push_reply(ChatReply {
                text: Some("other-final".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });

            // Run 5 (after session.reset): single reply.
            llm.push_reply(ChatReply {
                text: Some("post-reset".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });

            let tools = FakeTools::new(FakeTools::default_specs());
            let png = ToolImage {
                mime_type: "image/png".into(),
                data: vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 1],
            };
            let png_clone = png.clone();
            tools.set_handler(move |inv, _| {
                let png = png_clone.clone();
                async move {
                    if inv.arguments.get("item").and_then(Value::as_str) == Some("img") {
                        ToolResult {
                            outcome: ToolOutcome::Ok,
                            text: "[image image/png]".into(),
                            images: vec![png],
                        }
                    } else {
                        ToolResult::text(ToolOutcome::Ok, "tool-ok")
                    }
                }
            });

            let step = StdMutex::new(0usize);
            let link = ScriptedModelBeforeLink::new(move |call| {
                let mut n = step.lock().unwrap();
                *n += 1;
                let conv = call.data["conversation"].as_array().unwrap();
                match *n {
                    // Run 1 turn 1 & turn 2: continue.
                    1 | 2 => HookReply::Continue,
                    // Run 2 turn 1: replace middle of earlier run (turn 1 of Run 1 only!).
                    3 => {
                        let first_msg = conv[0]["message_id"].as_str().unwrap().to_owned();
                        HookReply::Modify {
                            data: serde_json::json!({
                                "replace_through": first_msg,
                                "text": "Summary of R1T1",
                            }),
                        }
                    }
                    // Run 2 turn 2: replace through current run's turn 1 (conv has R1T2 and R2T1).
                    4 => {
                        assert_eq!(conv.len(), 2);
                        let cur_t1_msg = conv[1]["message_id"].as_str().unwrap().to_owned();
                        HookReply::Modify {
                            data: serde_json::json!({
                                "replace_through": cur_t1_msg,
                                "text": "Summary through R2T1",
                            }),
                        }
                    }
                    // Run 3 (after reopen): replace with empty text through R2T2.
                    5 => {
                        let r2_t2_msg = conv[0]["message_id"].as_str().unwrap().to_owned();
                        HookReply::Modify {
                            data: serde_json::json!({
                                "replace_through": r2_t2_msg,
                                "text": "",
                            }),
                        }
                    }
                    _ => HookReply::Continue,
                }
            });

            let hooks: Arc<dyn HookRunner> =
                Arc::new(Hooks::new(settings.clone(), store.clone(), link.clone()));
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                (*settings).clone(),
                store.clone(),
                llm.clone(),
                tools.clone(),
                hooks,
                sched.clone(),
            );

            // Execute Run 1.
            engine
                .start_run(new_run_req("rep-1", Some("s-rep"), "r1-input"))
                .await
                .unwrap();
            let run1 = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run1, CancellationToken::new()).await,
                RunExit::Finished
            );

            // Execute Run 2.
            engine
                .start_run(new_run_req("rep-2", Some("s-rep"), "r2-input"))
                .await
                .unwrap();
            let run2 = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run2, CancellationToken::new()).await,
                RunExit::Finished
            );

            let reqs = llm.requests();
            // Request 2 (index 2) is Run 2 turn 1: R1T1 replaced by "Summary of R1T1", R1T2 kept, current input kept!
            assert_eq!(
                reqs[2].messages,
                vec![
                    ChatMessage::System("You are a helpful bot.".into()),
                    ChatMessage::User("Summary of R1T1".into()),
                    ChatMessage::Assistant {
                        text: Some("r1-final".into()),
                        reasoning: None,
                        calls: Vec::new(),
                    },
                    ChatMessage::User("r2-input".into()),
                ]
            );
            // Request 3 (index 3) is Run 2 turn 2: R2T1 replaced by "Summary through R2T1",
            // current run's own input STILL present, and R2T1's image NOT sent!
            assert_eq!(
                reqs[3].messages,
                vec![
                    ChatMessage::System("You are a helpful bot.".into()),
                    ChatMessage::User("Summary through R2T1\n\nr2-input".into()),
                ]
            );
            assert!(
                !reqs[3]
                    .messages
                    .iter()
                    .any(|m| matches!(m, ChatMessage::UserImages { .. })),
                "replaced turn's images must not be sent"
            );

            // Simulate restart: reopen SqliteStore on same DB and build a new Engine.
            drop(engine);
            drop(store);
            let store2 = Arc::new(SqliteStore::open(&db_path).await.unwrap());
            let hooks2: Arc<dyn HookRunner> =
                Arc::new(Hooks::new(settings.clone(), store2.clone(), link.clone()));
            let sched2 = FakeScheduler::new();
            let (engine2, _) = build_engine(
                (*settings).clone(),
                store2.clone(),
                llm.clone(),
                tools.clone(),
                hooks2,
                sched2.clone(),
            );

            // Execute Run 3: hook replaces through R2T2 with empty text `""` -> only system + current input!
            engine2
                .start_run(new_run_req("rep-3", Some("s-rep"), "r3-input"))
                .await
                .unwrap();
            let run3 = sched2.take_submitted().pop().unwrap();
            assert_eq!(
                engine2.execute(run3, CancellationToken::new()).await,
                RunExit::Finished
            );
            let reqs = llm.requests();
            assert_eq!(
                reqs[4].messages,
                vec![
                    ChatMessage::System("You are a helpful bot.".into()),
                    ChatMessage::User("r3-input".into()),
                ]
            );

            // Another session is NOT affected by `s-rep`'s replacement.
            engine2
                .start_run(new_run_req("rep-other", Some("s-other"), "other-input"))
                .await
                .unwrap();
            let run4 = sched2.take_submitted().pop().unwrap();
            assert_eq!(
                engine2.execute(run4, CancellationToken::new()).await,
                RunExit::Finished
            );
            let reqs = llm.requests();
            assert_eq!(
                reqs[5].messages,
                vec![
                    ChatMessage::System("You are a helpful bot.".into()),
                    ChatMessage::User("other-input".into()),
                ]
            );

            // Reset `s-rep`: clears replacement and history!
            engine2
                .reset_session(&SessionKey {
                    plugin: "discord".into(),
                    name: "s-rep".into(),
                })
                .await
                .unwrap();
            assert_eq!(
                store2
                    .session_replacement(&SessionKey {
                        plugin: "discord".into(),
                        name: "s-rep".into(),
                    })
                    .await
                    .unwrap(),
                None
            );

            engine2
                .start_run(new_run_req("rep-5", Some("s-rep"), "post-reset-input"))
                .await
                .unwrap();
            let run5 = sched2.take_submitted().pop().unwrap();
            assert_eq!(
                engine2.execute(run5, CancellationToken::new()).await,
                RunExit::Finished
            );
            let reqs = llm.requests();
            assert_eq!(
                reqs[6].messages,
                vec![
                    ChatMessage::System("You are a helpful bot.".into()),
                    ChatMessage::User("post-reset-input".into()),
                ]
            );
            assert!(link.calls().len() >= 5);
        })
        .await;
    }

    #[tokio::test]
    async fn model_before_overflow_too_long_retry_halving_and_context_too_long() {
        use std::sync::Mutex as StdMutex;
        use weftline::hooks::Hooks;
        use weftline::ports::{HookCallError, PluginLink};
        use weftline::settings::{HookSettings, OnFailure, PluginSettings, Secret};
        use weftline::types::{HookCall, HookReply};

        struct OverflowLink {
            handler: StdMutex<Box<dyn FnMut(HookCall) -> HookReply + Send>>,
            calls: StdMutex<Vec<HookCall>>,
        }
        impl OverflowLink {
            fn new(f: impl FnMut(HookCall) -> HookReply + Send + 'static) -> Arc<Self> {
                Arc::new(Self {
                    handler: StdMutex::new(Box::new(f)),
                    calls: StdMutex::new(Vec::new()),
                })
            }
            fn calls(&self) -> Vec<HookCall> {
                self.calls.lock().unwrap().clone()
            }
        }
        #[async_trait]
        impl PluginLink for OverflowLink {
            async fn call_hook(
                &self,
                _plugin: &str,
                call: HookCall,
                _timeout: Duration,
            ) -> Result<HookReply, HookCallError> {
                self.calls.lock().unwrap().push(call.clone());
                let mut f = self.handler.lock().unwrap();
                Ok(f(call))
            }
        }

        with_timeout(async {
            let (_dir, store) = open_store().await;
            let mut settings = default_settings();
            settings.plugins.insert(
                "compactor".into(),
                PluginSettings {
                    token: Secret::new("tok-compactor-5678"),
                    can_trigger: false,
                    can_subscribe: false,
                    hooks: [HookPoint::ModelBefore].into_iter().collect(),
                    agents: Default::default(),
                    observe: Default::default(),
                    context: Default::default(),
                },
            );
            settings
                .agents
                .get_mut("bot")
                .unwrap()
                .hooks
                .push(HookSettings {
                    plugin: "compactor".into(),
                    point: HookPoint::ModelBefore,
                    mode: HookMode::Mutate,
                    match_tools: None,
                    timeout: Duration::from_secs(5),
                    on_failure: OnFailure::Continue,
                    max_added_bytes: 32 * 1024,
                });
            let settings = Arc::new(settings);

            // Case 1: `too_long` hook replaces history -> retry succeeds without halving.
            let llm1 = FakeLlm::new();
            llm1.push_reply(ChatReply {
                text: Some("old-1".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });
            llm1.push_error(LlmError::ContextTooLong("overflow".into()));
            llm1.push_reply(ChatReply {
                text: Some("recovered-via-hook".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });
            let link1 = OverflowLink::new(|call| {
                if call.data["reason"].as_str() == Some("too_long") {
                    let msg_id = call.data["conversation"][0]["message_id"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    HookReply::Modify {
                        data: serde_json::json!({
                            "replace_through": msg_id,
                            "text": "compacted-on-overflow",
                        }),
                    }
                } else {
                    HookReply::Continue
                }
            });
            let hooks1: Arc<dyn HookRunner> =
                Arc::new(Hooks::new(settings.clone(), store.clone(), link1.clone()));
            let sched1 = FakeScheduler::new();
            let (engine1, _) = build_engine(
                (*settings).clone(),
                store.clone(),
                llm1.clone(),
                FakeTools::new(Vec::new()),
                hooks1,
                sched1.clone(),
            );
            engine1
                .start_run(new_run_req("ov1-a", Some("s-ov1"), "first"))
                .await
                .unwrap();
            let r = sched1.take_submitted().pop().unwrap();
            assert_eq!(
                engine1.execute(r, CancellationToken::new()).await,
                RunExit::Finished
            );
            let r2 = engine1
                .start_run(new_run_req("ov1-b", Some("s-ov1"), "second"))
                .await
                .unwrap();
            let run = sched1.take_submitted().pop().unwrap();
            assert_eq!(
                engine1.execute(run, CancellationToken::new()).await,
                RunExit::Finished
            );
            assert_eq!(
                engine1.get_run("discord", &r2.run_id).await.unwrap().status,
                RunStatus::Completed
            );
            let c1 = link1.calls();
            assert_eq!(c1.len(), 3); // r1 turn, r2 turn, r2 too_long
            assert_eq!(c1[1].data["reason"], serde_json::json!("turn"));
            assert_eq!(c1[2].data["reason"], serde_json::json!("too_long"));
            assert_ne!(c1[1].hook_id, c1[2].hook_id);

            // Case 2: `too_long` hook returns Continue (nothing replaced) -> halves history,
            // and if STILL too long at 0 history, fails with ContextTooLong without re-asking `too_long`.
            let llm2 = FakeLlm::new();
            llm2.push_reply(ChatReply {
                text: Some("seed-2".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });
            llm2.push_error(LlmError::ContextTooLong("too long 1".into()));
            llm2.push_error(LlmError::ContextTooLong("too long 2".into()));
            let link2 = OverflowLink::new(|_| HookReply::Continue);
            let hooks2: Arc<dyn HookRunner> =
                Arc::new(Hooks::new(settings.clone(), store.clone(), link2.clone()));
            let sched2 = FakeScheduler::new();
            let (engine2, _) = build_engine(
                (*settings).clone(),
                store.clone(),
                llm2.clone(),
                FakeTools::new(Vec::new()),
                hooks2,
                sched2.clone(),
            );
            engine2
                .start_run(new_run_req("ov2-a", Some("s-ov2"), "seed"))
                .await
                .unwrap();
            let r = sched2.take_submitted().pop().unwrap();
            assert_eq!(
                engine2.execute(r, CancellationToken::new()).await,
                RunExit::Finished
            );
            let r_fail = engine2
                .start_run(new_run_req("ov2-b", Some("s-ov2"), "boom"))
                .await
                .unwrap();
            let run = sched2.take_submitted().pop().unwrap();
            assert_eq!(
                engine2.execute(run, CancellationToken::new()).await,
                RunExit::Finished
            );
            let view = engine2.get_run("discord", &r_fail.run_id).await.unwrap();
            assert_eq!(view.status, RunStatus::Failed);
            assert_eq!(view.error.unwrap().code, FailureCode::ContextTooLong);
            let too_long_calls: Vec<_> = link2
                .calls()
                .into_iter()
                .filter(|c| c.data["reason"].as_str() == Some("too_long"))
                .collect();
            assert_eq!(too_long_calls.len(), 1, "too_long must be asked only once");
        })
        .await;
    }

    #[tokio::test]
    async fn steer_during_tool_model_suspended_and_cancelled_failed_history() {
        use weftline::types::{ChatMessage, HookDecision, WhenBusy};

        with_timeout(async {
            let (_dir, store) = open_store().await;

            // --- Part A: steer during tool call AND during final model call ---
            let tool_entered = Arc::new(tokio::sync::Notify::new());
            let tool_release = Arc::new(tokio::sync::Notify::new());
            let llm_t2_entered = Arc::new(tokio::sync::Notify::new());
            let llm_t2_release = Arc::new(tokio::sync::Notify::new());

            let llm = FakeLlm::new();
            // Turn 1: calls tool.
            llm.push_reply(ChatReply {
                text: None,
                reasoning: None,
                calls: vec![ModelToolCall {
                    id: "c1".into(),
                    name: "srv__safe".into(),
                    arguments: r#"{"item":"x"}"#.into(),
                }],
                usage: None,
            });
            // Turn 2: pauses while streaming/running so we steer during model call, returns NO tool calls!
            let e2 = Arc::clone(&llm_t2_entered);
            let r2 = Arc::clone(&llm_t2_release);
            llm.push_handler(move |_req, _on_text, _cancel| {
                let e2 = Arc::clone(&e2);
                let r2 = Arc::clone(&r2);
                Box::pin(async move {
                    e2.notify_one();
                    r2.notified().await;
                    Ok(ChatReply {
                        text: Some("turn2-done".into()),
                        reasoning: None,
                        calls: Vec::new(),
                        usage: None,
                    })
                })
            });
            // Turn 3: triggered by the steered message that arrived during Turn 2!
            llm.push_reply(ChatReply {
                text: Some("turn3-final".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });

            let tools = FakeTools::new(FakeTools::default_specs());
            let te = Arc::clone(&tool_entered);
            let tr = Arc::clone(&tool_release);
            tools.set_handler(move |_inv, _cancel| {
                let te = Arc::clone(&te);
                let tr = Arc::clone(&tr);
                async move {
                    te.notify_one();
                    tr.notified().await;
                    ToolResult::text(ToolOutcome::Ok, "tool-done")
                }
            });

            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm.clone(),
                tools,
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );

            let r_init = engine
                .start_run(new_run_req("st-a-1", Some("s-st-a"), "start-a"))
                .await
                .unwrap();
            let run = sched.take_submitted().pop().unwrap();

            let eng_exec = Arc::clone(&engine);
            let exec_task =
                tokio::spawn(async move { eng_exec.execute(run, CancellationToken::new()).await });

            // Wait until Turn 1's tool is running, then steer `msg-during-tool`.
            tool_entered.notified().await;
            let mut st_tool = new_run_req("st-a-tool", Some("s-st-a"), "msg-during-tool");
            st_tool.when_busy = WhenBusy::Steer;
            let acc_tool = engine.start_run(st_tool).await.unwrap();
            assert_eq!(acc_tool.run_id, r_init.run_id);
            assert_eq!(acc_tool.steered, Some(true));
            assert!(!acc_tool.duplicate);
            tool_release.notify_one();

            // Wait until Turn 2's model call is in flight, then steer `msg-during-model`.
            llm_t2_entered.notified().await;
            let mut st_model = new_run_req("st-a-model", Some("s-st-a"), "msg-during-model");
            st_model.when_busy = WhenBusy::Steer;
            let acc_model = engine.start_run(st_model).await.unwrap();
            assert_eq!(acc_model.run_id, r_init.run_id);
            assert_eq!(acc_model.steered, Some(true));
            llm_t2_release.notify_one();

            assert_eq!(exec_task.await.unwrap(), RunExit::Finished);
            let view = engine.get_run("discord", &r_init.run_id).await.unwrap();
            assert_eq!(view.status, RunStatus::Completed);
            assert_eq!(view.text.as_deref(), Some("turn3-final"));

            let reqs = llm.requests();
            assert_eq!(reqs.len(), 3);
            assert!(
                reqs[1]
                    .messages
                    .iter()
                    .any(|m| matches!(m, ChatMessage::User(t) if t == "msg-during-tool")),
                "Turn 2 must contain msg-during-tool: {:?}",
                reqs[1].messages
            );
            assert!(
                reqs[2]
                    .messages
                    .iter()
                    .any(|m| matches!(m, ChatMessage::User(t) if t == "msg-during-model")),
                "Turn 3 must contain msg-during-model: {:?}",
                reqs[2].messages
            );

            // --- Part B: steer while suspended on tool.before gate ---
            let llm_b = FakeLlm::new();
            llm_b.push_reply(ChatReply {
                text: None,
                reasoning: None,
                calls: vec![ModelToolCall {
                    id: "c_susp".into(),
                    name: "srv__unsafe".into(),
                    arguments: r#"{"item":"y"}"#.into(),
                }],
                usage: None,
            });
            llm_b.push_reply(ChatReply {
                text: Some("after-resume".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });
            let susp_hooks = SuspendingGateHooks::new(
                store.clone(),
                HookPoint::ToolBefore,
                Utc::now() + chrono::Duration::seconds(60),
            );
            let sched_b = FakeScheduler::new();
            let (engine_b, _) = build_engine(
                default_settings(),
                store.clone(),
                llm_b.clone(),
                FakeTools::new(FakeTools::default_specs()),
                susp_hooks.clone(),
                sched_b.clone(),
            );
            let r_susp = engine_b
                .start_run(new_run_req("st-b-1", Some("s-st-b"), "need-approval"))
                .await
                .unwrap();
            let run_b = sched_b.take_submitted().pop().unwrap();
            assert_eq!(
                engine_b.execute(run_b, CancellationToken::new()).await,
                RunExit::Suspended
            );

            // Steer while suspended -> accepted, status is Suspended, gate still open!
            let mut st_susp = new_run_req("st-b-steer", Some("s-st-b"), "msg-while-suspended");
            st_susp.when_busy = WhenBusy::Steer;
            let acc_susp = engine_b.start_run(st_susp).await.unwrap();
            assert_eq!(acc_susp.run_id, r_susp.run_id);
            assert_eq!(acc_susp.status, RunStatus::Suspended);
            assert_eq!(acc_susp.steered, Some(true));

            // Resolve the gate -> run resumes and delivers `msg-while-suspended` on Turn 2!
            let hook_id = susp_hooks.hook_id().expect("suspended hook id");
            engine_b
                .resolve_hook("approval", &hook_id, HookDecision::Continue, None)
                .await
                .unwrap();
            let run_b2 = sched_b.take_submitted().pop().unwrap();
            assert_eq!(
                engine_b.execute(run_b2, CancellationToken::new()).await,
                RunExit::Finished
            );
            let reqs_b = llm_b.requests();
            assert_eq!(reqs_b.len(), 2);
            assert!(
                reqs_b[1]
                    .messages
                    .iter()
                    .any(|m| matches!(m, ChatMessage::User(t) if t == "msg-while-suspended")),
                "Turn 2 after resume must contain msg-while-suspended"
            );

            // --- Part C: failed run leaves undelivered/unanswered steered messages in next run's history ---
            let llm_c = FakeLlm::new();
            llm_c.push_error(LlmError::Failed("boom".into()));
            llm_c.push_reply(ChatReply {
                text: Some("saw-history".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });
            let sched_c = FakeScheduler::new();
            let (engine_c, _) = build_engine(
                default_settings(),
                store.clone(),
                llm_c.clone(),
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(store.clone()),
                sched_c.clone(),
            );
            let r_fail = engine_c
                .start_run(new_run_req("st-c-1", Some("s-st-c"), "will-fail"))
                .await
                .unwrap();
            let run_c1 = sched_c.take_submitted().pop().unwrap();
            // Move to Running, steer two messages before Turn 1 fails!
            store.begin_run(&run_c1.id).await.unwrap();
            for label in ["lost-1", "lost-2"] {
                let mut s = new_run_req(&format!("st-c-{label}"), Some("s-st-c"), label);
                s.when_busy = WhenBusy::Steer;
                let a = engine_c.start_run(s).await.unwrap();
                assert_eq!(a.run_id, r_fail.run_id);
                assert_eq!(a.steered, Some(true));
            }
            assert_eq!(
                engine_c.execute(run_c1, CancellationToken::new()).await,
                RunExit::Finished
            );
            assert_eq!(
                engine_c
                    .get_run("discord", &r_fail.run_id)
                    .await
                    .unwrap()
                    .status,
                RunStatus::Failed
            );

            // Next run in same session sees `lost-1` and `lost-2` in order, once!
            engine_c
                .start_run(new_run_req("st-c-2", Some("s-st-c"), "after-fail"))
                .await
                .unwrap();
            let run_c2 = sched_c.take_submitted().pop().unwrap();
            assert_eq!(
                engine_c.execute(run_c2, CancellationToken::new()).await,
                RunExit::Finished
            );
            let reqs_c = llm_c.requests();
            let last_msgs = &reqs_c[1].messages;
            let joined: String = last_msgs
                .iter()
                .filter_map(|m| match m {
                    ChatMessage::User(t) => Some(t.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            let p1 = joined.find("lost-1").expect("lost-1 in history");
            let p2 = joined.find("lost-2").expect("lost-2 in history");
            let p3 = joined.find("after-fail").expect("after-fail in history");
            assert!(p1 < p2 && p2 < p3, "order wrong: {joined:?}");
            assert_eq!(joined.matches("lost-1").count(), 1);
            assert_eq!(joined.matches("lost-2").count(), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn steer_completion_race_stress_counts_every_message_once() {
        use weftline::types::{ChatMessage, WhenBusy};

        with_timeout(async {
            let (_dir, store) = open_store().await;
            let seen_tags = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

            let llm = FakeLlm::new();
            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                default_settings(),
                store.clone(),
                llm.clone(),
                FakeTools::new(Vec::new()),
                PassThroughHooks::new(store.clone()),
                sched.clone(),
            );

            const ROUNDS: usize = 25;
            for round in 0..ROUNDS {
                let session = format!("s-race-{round}");
                let tag = format!("RACE_TAG_{round}");

                // Push enough replies for up to 2 LLM calls (active run turn 1 + either turn 2 or fallback run).
                for _ in 0..3 {
                    let seen = Arc::clone(&seen_tags);
                    let tag_c = tag.clone();
                    llm.push_handler(move |req, _on_text, _cancel| {
                        let seen = Arc::clone(&seen);
                        let tag_c = tag_c.clone();
                        Box::pin(async move {
                            // Count only the newest user message containing this tag on its first appearance
                            // in a turn (record if the last user message contains the tag).
                            if let Some(ChatMessage::User(t)) = req.messages.last()
                                && t.contains(&tag_c)
                            {
                                seen.lock().unwrap().push(tag_c);
                            }
                            Ok(ChatReply {
                                text: Some("ok".into()),
                                reasoning: None,
                                calls: Vec::new(),
                                usage: None,
                            })
                        })
                    });
                }

                engine
                    .start_run(new_run_req(
                        &format!("race-init-{round}"),
                        Some(&session),
                        "initial",
                    ))
                    .await
                    .unwrap();
                let run1 = sched.take_submitted().pop().unwrap();

                let eng_exec = Arc::clone(&engine);
                let eng_steer = Arc::clone(&engine);
                let session_c = session.clone();
                let tag_c = tag.clone();

                let exec_fut =
                    tokio::spawn(
                        async move { eng_exec.execute(run1, CancellationToken::new()).await },
                    );
                let steer_fut = tokio::spawn(async move {
                    let mut req =
                        new_run_req(&format!("race-steer-{round}"), Some(&session_c), &tag_c);
                    req.when_busy = WhenBusy::Steer;
                    eng_steer.start_run(req).await.unwrap()
                });

                let (exit1, acc) = tokio::join!(exec_fut, steer_fut);
                assert_eq!(exit1.unwrap(), RunExit::Finished);
                let acc = acc.unwrap();

                // If steer fell back to queue, execute the queued fallback run too.
                if acc.steered == Some(false) {
                    let fallback_run = sched.take_submitted().pop().expect("fallback queued run");
                    assert_eq!(fallback_run.id, acc.run_id);
                    assert_eq!(
                        engine.execute(fallback_run, CancellationToken::new()).await,
                        RunExit::Finished
                    );
                }

                // Clear any unused handlers from this round.
                llm.handlers.lock().unwrap().clear();
            }

            let counts = seen_tags.lock().unwrap();
            for round in 0..ROUNDS {
                let tag = format!("RACE_TAG_{round}");
                let n = counts.iter().filter(|t| *t == &tag).count();
                assert_eq!(
                    n, 1,
                    "steered message {tag} must appear in LLM requests exactly once, got {n}"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn steer_with_model_before_hook_read_bytes_and_replacements() {
        use std::sync::Mutex as StdMutex;
        use weftline::hooks::Hooks;
        use weftline::ports::{HookCallError, PluginLink};
        use weftline::settings::{HookSettings, OnFailure, PluginSettings, Secret};
        use weftline::types::{ChatMessage, HookCall, HookReadEntry, HookReply, WhenBusy};

        with_timeout(async {
            let (_dir, store) = open_store().await;
            let mut settings = default_settings();
            settings.plugins.insert(
                "compactor".into(),
                PluginSettings {
                    token: Secret::new("tok-compactor-steer"),
                    can_trigger: false,
                    can_subscribe: false,
                    hooks: [HookPoint::ModelBefore].into_iter().collect(),
                    agents: Default::default(),
                    observe: Default::default(),
                    context: Default::default(),
                },
            );
            settings
                .agents
                .get_mut("bot")
                .unwrap()
                .hooks
                .push(HookSettings {
                    plugin: "compactor".into(),
                    point: HookPoint::ModelBefore,
                    mode: HookMode::Mutate,
                    match_tools: None,
                    timeout: Duration::from_secs(5),
                    on_failure: OnFailure::Block,
                    max_added_bytes: 32 * 1024,
                });
            let settings = Arc::new(settings);

            // Seed Run 1 (fails on turn 2 after turn 1 succeeds, with a trailing steered message).
            let r1_new = new_run_req("smb-r1", Some("s-smb"), "r1-in");
            let CreateRun::Created(r1) = store.create_run(r1_new, 100, &[], None).await.unwrap()
            else {
                panic!("created");
            };
            store.begin_run(&r1.id).await.unwrap();
            store.finish_before(&r1.id).await.unwrap();
            store
                .record_reply(
                    &r1.id,
                    1,
                    &MessageId("msg_r1_t1".into()),
                    &ChatReply {
                        text: Some("r1-t1-reply".into()),
                        reasoning: None,
                        calls: Vec::new(),
                        usage: None,
                    },
                )
                .await
                .unwrap();
            // Steer a message into Run 1 that never gets a reply because Run 1 fails.
            let mut trail = new_run_req("smb-r1-trail", Some("s-smb"), "r1-trailing-steer");
            trail.when_busy = WhenBusy::Steer;
            store
                .create_run(
                    trail,
                    100,
                    &[],
                    Some(weftline::ports::SteerPolicy {
                        has_run_before_gate: false,
                        max_turns: 10,
                        model_vision: false,
                    }),
                )
                .await
                .unwrap();
            store
                .fail_run(
                    &r1.id,
                    &RunError {
                        code: FailureCode::LlmError,
                        message: "failed".into(),
                    },
                )
                .await
                .unwrap();

            // Run 2: turn 1 replaces msg_r1_t1 (must NOT hide r1-trailing-steer!),
            // then gets a steered message `r2-steer` before turn 2;
            // turn 2 checks hook.read and bytes!
            let llm = FakeLlm::new();
            llm.push_reply(ChatReply {
                text: Some("r2-t1-reply".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });
            llm.push_reply(ChatReply {
                text: Some("r2-t2-reply".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });
            llm.push_reply(ChatReply {
                text: Some("r3-t1-reply".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            });

            let hooks_holder: Arc<StdMutex<Option<Arc<Hooks>>>> = Arc::new(StdMutex::new(None));
            let read_pages: Arc<StdMutex<Vec<Vec<HookReadEntry>>>> =
                Arc::new(StdMutex::new(Vec::new()));
            let conv_bytes: Arc<StdMutex<Vec<serde_json::Value>>> =
                Arc::new(StdMutex::new(Vec::new()));
            let step = Arc::new(StdMutex::new(0usize));

            struct InspectLink {
                hooks_holder: Arc<StdMutex<Option<Arc<Hooks>>>>,
                read_pages: Arc<StdMutex<Vec<Vec<HookReadEntry>>>>,
                conv_bytes: Arc<StdMutex<Vec<serde_json::Value>>>,
                step: Arc<StdMutex<usize>>,
            }
            #[async_trait]
            impl PluginLink for InspectLink {
                async fn call_hook(
                    &self,
                    plugin: &str,
                    call: HookCall,
                    _timeout: Duration,
                ) -> Result<HookReply, HookCallError> {
                    let h = self.hooks_holder.lock().unwrap().clone().unwrap();
                    let page = h.read_hook(plugin, &call.hook_id, None, 65536).unwrap();
                    self.read_pages.lock().unwrap().push(page.entries);
                    self.conv_bytes
                        .lock()
                        .unwrap()
                        .push(call.data["conversation"].clone());
                    let mut n = self.step.lock().unwrap();
                    *n += 1;
                    match *n {
                        // Run 2 turn 1: replace msg_r1_t1.
                        1 => Ok(HookReply::Modify {
                            data: serde_json::json!({
                                "replace_through": "msg_r1_t1",
                                "text": "replaced-r1-t1",
                            }),
                        }),
                        // Run 2 turn 2: continue (let r2-steer be paired with r2-t2-reply).
                        2 => Ok(HookReply::Continue),
                        // Run 3 turn 1: replace r2-t1-reply -> NOW r1-trailing-steer MUST be hidden!
                        3 => {
                            let r2_t1_id = call.data["conversation"][0]["message_id"]
                                .as_str()
                                .unwrap()
                                .to_owned();
                            Ok(HookReply::Modify {
                                data: serde_json::json!({
                                    "replace_through": r2_t1_id,
                                    "text": "replaced-r2-t1",
                                }),
                            })
                        }
                        _ => Ok(HookReply::Continue),
                    }
                }
            }

            let link = Arc::new(InspectLink {
                hooks_holder: Arc::clone(&hooks_holder),
                read_pages: Arc::clone(&read_pages),
                conv_bytes: Arc::clone(&conv_bytes),
                step: Arc::clone(&step),
            });
            let hooks = Arc::new(Hooks::new(settings.clone(), store.clone(), link));
            *hooks_holder.lock().unwrap() = Some(Arc::clone(&hooks));

            let sched = FakeScheduler::new();
            let (engine, _) = build_engine(
                (*settings).clone(),
                store.clone(),
                llm.clone(),
                FakeTools::new(Vec::new()),
                hooks as Arc<dyn HookRunner>,
                sched.clone(),
            );

            // Start Run 2, steer `r2-steer` once turn 1 reply is recorded (actually steer while running on turn 1?
            // No, steer right after turn 1 starts? Let's pause turn 1? Even simpler: Run 2 turn 1 has no tool calls,
            // so steer during turn 1!). Let's instead put a tiny handler on Run 2 turn 1? Actually Run 2 turn 1 is
            // already queued in `llm`; let's steer after `begin_run` — wait, `deliver_steered` at start of turn 1
            // would deliver it to turn 1! To deliver it to turn 2, let's check turn 1 -> `r2-steer` delivered at turn 1
            // STILL proves bytes & hook.read! Even better, let's verify Run 2 turn 1's LLM request has `r1-trailing-steer`!
            let r2 = engine
                .start_run(new_run_req("smb-r2", Some("s-smb"), "r2-in"))
                .await
                .unwrap();
            let run2 = sched.take_submitted().pop().unwrap();
            store.begin_run(&run2.id).await.unwrap();
            let mut s2 = new_run_req("smb-r2-steer", Some("s-smb"), "r2-steer");
            s2.when_busy = WhenBusy::Steer;
            assert_eq!(engine.start_run(s2).await.unwrap().steered, Some(true));

            assert_eq!(
                engine.execute(run2, CancellationToken::new()).await,
                RunExit::Finished
            );

            // Run 2 LLM request (index 0): replaced-r1-t1 MUST NOT hide r1-trailing-steer!
            let reqs = llm.requests();
            let r2_user: String = reqs[0]
                .messages
                .iter()
                .filter_map(|m| match m {
                    ChatMessage::User(t) => Some(t.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                r2_user.contains("replaced-r1-t1")
                    && r2_user.contains("r1-trailing-steer")
                    && r2_user.contains("r2-in")
                    && r2_user.contains("r2-steer"),
                "Run 2 request must keep r1-trailing-steer + r2-steer: {r2_user:?}"
            );

            // Run 2's hook.read listed `r2-steer` as an `input` entry!
            {
                let pages = read_pages.lock().unwrap();
                assert!(
                    pages[0].iter().any(
                        |e| matches!(e, HookReadEntry::Input { input, .. } if input == "r2-steer")
                    ),
                    "hook.read must list delivered steered message as input entry: {:?}",
                    pages[0]
                );
            }

            // Run 3: step 2 in InspectLink -> actually step 2 was Run 3 turn 1 (since Run 2 had 1 turn)!
            // Let's check Run 3's conversation[0].bytes: r2-in(5) + r2-steer(8) + r2-t1-reply(11) = 24!
            engine
                .start_run(new_run_req("smb-r3", Some("s-smb"), "r3-in"))
                .await
                .unwrap();
            let run3 = sched.take_submitted().pop().unwrap();
            assert_eq!(
                engine.execute(run3, CancellationToken::new()).await,
                RunExit::Finished
            );
            let convs = conv_bytes.lock().unwrap();
            assert_eq!(
                convs[1][0]["bytes"],
                serde_json::json!("r2-in".len() + "r2-steer".len() + "r2-t1-reply".len()),
                "turn bytes must count steered message text: {:?}",
                convs[1]
            );
            let _ = r2;
        })
        .await;
    }
}
