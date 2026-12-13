use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::{Notify, watch};

use weftline::hooks::Hooks;
use weftline::ports::{
    CancelRun, CreateRun, HookCallError, HookRunner, OpenSubscription, PluginLink, ResetSession,
    ResolveHook, RunBefore, Store, StoreError, StoreResult, SuspendHook, ToolBefore,
};
use weftline::settings::{
    AgentSettings, AgentToolSettings, Bind, HookSettings, LimitSettings, OnFailure,
    PerContextLimit, PluginSettings, Replay, Secret, ServerSettings, Settings,
};
use weftline::store::SqliteStore;
use weftline::types::{
    CallId, ChatReply, Context, ContextKey, ContextValue, Cursor, EventBatch, EventFilter,
    HookCall, HookDecision, HookId, HookMode, HookPoint, HookRecord, HookReply, HookSlot,
    Injections, InputPart, JsonObject, MessageId, ModelToolCall, NamedText, NewRun, PastRun,
    QualifiedTool, Run, RunError, RunId, RunState, SubscribeFrom, Timestamp, ToolCall, ToolResult,
    WhenBusy,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(15);

// ---------------------------------------------------------------- helpers

async fn with_timeout<F: Future>(fut: F) -> F::Output {
    tokio::time::timeout(TEST_TIMEOUT, fut)
        .await
        .expect("test timed out")
}

#[derive(Clone, Debug)]
struct RecordedCall {
    plugin: String,
    call: HookCall,
    timeout: Duration,
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type DynResponder = Box<dyn FnOnce(HookCall) -> BoxFuture<Result<HookReply, HookCallError>> + Send>;

enum Step {
    Immediate(Result<HookReply, HookCallError>),
    Dynamic(DynResponder),
}

#[derive(Default)]
struct ScriptedLink {
    calls: Mutex<Vec<RecordedCall>>,
    queues: Mutex<BTreeMap<String, VecDeque<Step>>>,
}

impl ScriptedLink {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn push(&self, plugin: &str, reply: Result<HookReply, HookCallError>) {
        self.queues
            .lock()
            .unwrap()
            .entry(plugin.to_owned())
            .or_default()
            .push_back(Step::Immediate(reply));
    }

    fn push_fn<F, Fut>(&self, plugin: &str, f: F)
    where
        F: FnOnce(HookCall) -> Fut + Send + 'static,
        Fut: Future<Output = Result<HookReply, HookCallError>> + Send + 'static,
    {
        self.queues
            .lock()
            .unwrap()
            .entry(plugin.to_owned())
            .or_default()
            .push_back(Step::Dynamic(Box::new(move |call| Box::pin(f(call)))));
    }

    fn recorded(&self) -> Vec<RecordedCall> {
        self.calls.lock().unwrap().clone()
    }

    fn clear_recorded(&self) {
        self.calls.lock().unwrap().clear();
    }
}

#[async_trait]
impl PluginLink for ScriptedLink {
    async fn call_hook(
        &self,
        plugin: &str,
        call: HookCall,
        timeout: Duration,
    ) -> Result<HookReply, HookCallError> {
        self.calls.lock().unwrap().push(RecordedCall {
            plugin: plugin.to_owned(),
            call: call.clone(),
            timeout,
        });
        let step = self
            .queues
            .lock()
            .unwrap()
            .get_mut(plugin)
            .and_then(VecDeque::pop_front)
            .unwrap_or_else(|| panic!("no scripted reply left for plugin '{plugin}'"));
        match step {
            Step::Immediate(res) => res,
            Step::Dynamic(f) => f(call).await,
        }
    }
}

fn default_plugin(context_keys: &[&str]) -> PluginSettings {
    PluginSettings {
        token: Secret::new("tok"),
        can_trigger: true,
        can_subscribe: true,
        hooks: [HookPoint::RunBefore, HookPoint::ToolBefore]
            .into_iter()
            .collect(),
        agents: ["agent-a".to_owned()].into_iter().collect(),
        observe: BTreeSet::new(),
        context: context_keys
            .iter()
            .map(|k| ContextKey((*k).to_owned()))
            .collect(),
    }
}

fn hook_cfg(plugin: &str, point: HookPoint, mode: HookMode, on_failure: OnFailure) -> HookSettings {
    HookSettings {
        plugin: plugin.to_owned(),
        point,
        mode,
        match_tools: None,
        timeout: Duration::from_secs(5),
        on_failure,
        max_added_bytes: 32 * 1024,
    }
}

fn base_settings(
    plugins: BTreeMap<String, PluginSettings>,
    hooks: Vec<HookSettings>,
    tools: BTreeMap<QualifiedTool, AgentToolSettings>,
) -> Arc<Settings> {
    let mut agents = BTreeMap::new();
    agents.insert(
        "agent-a".to_owned(),
        AgentSettings {
            model: "main".to_owned(),
            prompt: "You are helpful.".to_owned(),
            max_turns: 20,
            history_runs: 20,
            max_tool_result_bytes: 64 * 1024,
            tools,
            hooks,
        },
    );
    Arc::new(Settings {
        server: ServerSettings {
            listen: "127.0.0.1:0".to_owned(),
            database: "/tmp/unused.db".into(),
            cancel_grace: Duration::from_secs(10),
            max_suspend: Duration::from_secs(3600),
            max_message_bytes: 1024 * 1024,
        },
        models: BTreeMap::new(),
        plugins,
        tools: BTreeMap::new(),
        agents,
        limits: LimitSettings {
            llm_concurrency: 8,
            llm_reserve: BTreeMap::new(),
            queue_max: 200,
            per_context: Vec::new(),
            tool_concurrency: BTreeMap::new(),
        },
    })
}

async fn open_store() -> (TempDir, Arc<SqliteStore>) {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("weftline.db");
    let store = SqliteStore::open(&db).await.unwrap();
    (dir, Arc::new(store))
}

async fn create_running_run(store: &SqliteStore, context: Context) -> RunState {
    let new = NewRun {
        plugin: "origin".to_owned(),
        agent: "agent-a".to_owned(),
        session: Some("sess-1".to_owned()),
        request_id: format!("req-{}", uuid::Uuid::now_v7().simple()),
        fingerprint: "fp".to_owned(),
        input: vec![InputPart::Text {
            text: "hello".to_owned(),
        }],
        context,
        metadata: None,
        when_busy: WhenBusy::Queue,
    };
    let CreateRun::Created(run) = store.create_run(new, 200, &[]).await.unwrap() else {
        panic!("expected Created");
    };
    store.begin_run(&run.id).await.unwrap();
    store.load_run(&run.id).await.unwrap()
}

async fn create_pending_call(
    store: &SqliteStore,
    run_id: &RunId,
    wire_name: &str,
    raw_arguments: &str,
) -> ToolCall {
    let reply = ChatReply {
        text: None,
        reasoning: None,
        calls: vec![ModelToolCall {
            id: "prov-1".to_owned(),
            name: wire_name.to_owned(),
            arguments: raw_arguments.to_owned(),
        }],
        usage: None,
    };
    let turn = store
        .record_reply(run_id, 1, &MessageId::generate(), &reply)
        .await
        .unwrap();
    turn.calls.into_iter().next().unwrap()
}

fn json_obj(v: Value) -> JsonObject {
    v.as_object().unwrap().clone()
}

fn tool(server: &str, name: &str) -> QualifiedTool {
    QualifiedTool {
        server: server.to_owned(),
        tool: name.to_owned(),
    }
}

// ---------------------------------------------------------------- no hooks & before_done

#[tokio::test]
async fn no_hooks_configured_freezes_and_proceeds() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let settings = base_settings(BTreeMap::new(), Vec::new(), BTreeMap::new());
        let hooks = Hooks::new(settings, store.clone(), link.clone());

        let state = create_running_run(&store, Context::new()).await;
        let res = hooks.run_before(&state).await.unwrap();
        assert_eq!(res, RunBefore::Proceed(Injections::default()));
        assert!(link.recorded().is_empty());

        let reloaded = store.load_run(&state.run.id).await.unwrap();
        assert!(reloaded.before_done);
        assert_eq!(reloaded.injections, Some(Injections::default()));

        // Calling run_before again when before_done is true proceeds without asking anyone.
        let res2 = hooks.run_before(&reloaded).await.unwrap();
        assert_eq!(res2, RunBefore::Proceed(Injections::default()));
        assert!(link.recorded().is_empty());

        // tool_before with no hooks freezes and proceeds.
        let call = create_pending_call(&store, &state.run.id, "k8s__restart", r#"{"a":1}"#).await;
        let args = json_obj(json!({"a": 1}));
        let res = hooks
            .tool_before(
                &reloaded.run,
                &call,
                &tool("k8s", "restart"),
                args.clone(),
                &JsonObject::new(),
            )
            .await
            .unwrap();
        assert_eq!(res, ToolBefore::Proceed(args.clone()));
        assert!(link.recorded().is_empty());

        let reloaded2 = store.load_run(&state.run.id).await.unwrap();
        assert_eq!(reloaded2.turns[0].calls[0].frozen_arguments, Some(args));
    })
    .await;
}

#[tokio::test]
async fn run_before_already_done_returns_stored_injections_without_calling_hooks() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        plugins.insert("p1".to_owned(), default_plugin(&[]));
        let settings = base_settings(
            plugins,
            vec![
                hook_cfg(
                    "p1",
                    HookPoint::RunBefore,
                    HookMode::Mutate,
                    OnFailure::Continue,
                ),
                hook_cfg("p1", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
            ],
            BTreeMap::new(),
        );
        let hooks = Hooks::new(settings, store.clone(), link.clone());

        let state = create_running_run(&store, Context::new()).await;
        let stored = Injections {
            instructions: vec![NamedText {
                name: "soul".to_owned(),
                text: "be brief".to_owned(),
            }],
            background: Vec::new(),
        };
        store
            .freeze_injections(&state.run.id, &stored)
            .await
            .unwrap();
        store.finish_before(&state.run.id).await.unwrap();

        let reloaded = store.load_run(&state.run.id).await.unwrap();
        assert!(reloaded.before_done);

        // No replies queued in link; calling any hook would panic.
        let res = hooks.run_before(&reloaded).await.unwrap();
        assert_eq!(res, RunBefore::Proceed(stored));
        assert!(link.recorded().is_empty());
    })
    .await;
}

// ---------------------------------------------------------------- ordering & frozen value

#[tokio::test]
async fn mixed_configuration_order_and_gates_see_frozen_value() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        for p in ["g1", "m1", "g2", "m2", "other"] {
            plugins.insert(p.to_owned(), default_plugin(&[]));
        }

        // Deliberately interleaved gates and mutates, plus a tool.before hook that should be ignored in run_before.
        let hook_list = vec![
            hook_cfg("g1", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
            hook_cfg(
                "m1",
                HookPoint::RunBefore,
                HookMode::Mutate,
                OnFailure::Continue,
            ),
            hook_cfg(
                "other",
                HookPoint::ToolBefore,
                HookMode::Gate,
                OnFailure::Block,
            ),
            hook_cfg("g2", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
            hook_cfg(
                "m2",
                HookPoint::RunBefore,
                HookMode::Mutate,
                OnFailure::Continue,
            ),
        ];
        let settings = base_settings(plugins, hook_list, BTreeMap::new());
        let hooks = Hooks::new(settings, store.clone(), link.clone());

        link.push(
            "m1",
            Ok(HookReply::Modify {
                data: json!({
                    "instructions": [{"name": "a", "text": "one"}],
                    "unknown_field": 123
                }),
            }),
        );
        link.push(
            "m2",
            Ok(HookReply::Modify {
                data: json!({
                    "instructions": [{"name": "b", "text": "two"}],
                    "background": [{"name": "mem", "text": "ctx"}]
                }),
            }),
        );
        link.push("g1", Ok(HookReply::Continue));
        link.push("g2", Ok(HookReply::Continue));

        let state = create_running_run(&store, Context::new()).await;
        let res = hooks.run_before(&state).await.unwrap();

        let expected = Injections {
            instructions: vec![
                NamedText {
                    name: "a".to_owned(),
                    text: "one".to_owned(),
                },
                NamedText {
                    name: "b".to_owned(),
                    text: "two".to_owned(),
                },
            ],
            background: vec![NamedText {
                name: "mem".to_owned(),
                text: "ctx".to_owned(),
            }],
        };
        assert_eq!(res, RunBefore::Proceed(expected.clone()));

        let calls = link.recorded();
        let order: Vec<&str> = calls.iter().map(|c| c.plugin.as_str()).collect();
        assert_eq!(order, vec!["m1", "m2", "g1", "g2"]);

        // Mutates do NOT see `added`.
        assert!(calls[0].call.data.get("added").is_none());
        assert!(calls[1].call.data.get("added").is_none());

        // Gates see exact frozen `added`.
        let expected_added = serde_json::to_value(&expected).unwrap();
        assert_eq!(calls[2].call.data.get("added"), Some(&expected_added));
        assert_eq!(calls[3].call.data.get("added"), Some(&expected_added));
        assert_eq!(calls[2].call.timeout_ms, 5000);
        assert_eq!(calls[2].timeout, Duration::from_secs(5));
        assert_eq!(calls[2].call.session, "origin/sess-1");
    })
    .await;
}

#[tokio::test]
async fn tool_before_mixed_order_chaining_and_uses_freeze_arguments_return_value() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        for p in ["g1", "m1", "m2", "g2"] {
            plugins.insert(p.to_owned(), default_plugin(&[]));
        }

        let hook_list = vec![
            hook_cfg(
                "g1",
                HookPoint::ToolBefore,
                HookMode::Gate,
                OnFailure::Block,
            ),
            hook_cfg(
                "m1",
                HookPoint::ToolBefore,
                HookMode::Mutate,
                OnFailure::Continue,
            ),
            hook_cfg(
                "g2",
                HookPoint::ToolBefore,
                HookMode::Gate,
                OnFailure::Block,
            ),
            hook_cfg(
                "m2",
                HookPoint::ToolBefore,
                HookMode::Mutate,
                OnFailure::Continue,
            ),
        ];
        let settings = base_settings(plugins, hook_list, BTreeMap::new());
        let hooks = Hooks::new(settings.clone(), store.clone(), link.clone());

        let state = create_running_run(&store, Context::new()).await;
        let call = create_pending_call(&store, &state.run.id, "k8s__scale", r#"{"n":1}"#).await;

        link.push(
            "m1",
            Ok(HookReply::Modify {
                data: json!({"arguments": {"n": 2, "step": "m1"}, "ignored": true}),
            }),
        );
        link.push(
            "m2",
            Ok(HookReply::Modify {
                data: json!({"arguments": {"n": 3, "step": "m2"}}),
            }),
        );
        link.push("g1", Ok(HookReply::Continue));
        link.push("g2", Ok(HookReply::Continue));

        let bound = json_obj(json!({"owner": "alice"}));
        let res = hooks
            .tool_before(
                &state.run,
                &call,
                &tool("k8s", "scale"),
                json_obj(json!({"n": 1})),
                &bound,
            )
            .await
            .unwrap();

        let expected = json_obj(json!({"n": 3, "step": "m2"}));
        assert_eq!(res, ToolBefore::Proceed(expected.clone()));

        let calls = link.recorded();
        let order: Vec<&str> = calls.iter().map(|c| c.plugin.as_str()).collect();
        assert_eq!(order, vec!["m1", "m2", "g1", "g2"]);

        // m1 sees original, m2 sees m1's output, g1 & g2 see frozen.
        assert_eq!(calls[0].call.data["arguments"], json!({"n": 1}));
        assert_eq!(
            calls[1].call.data["arguments"],
            json!({"n": 2, "step": "m1"})
        );
        assert_eq!(
            calls[2].call.data["arguments"],
            json!({"n": 3, "step": "m2"})
        );
        assert_eq!(
            calls[3].call.data["arguments"],
            json!({"n": 3, "step": "m2"})
        );
        assert_eq!(calls[0].call.data["tool"], json!("k8s.scale"));
        assert_eq!(calls[0].call.data["bound"], json!({"owner": "alice"}));

        // Now test that if DB already has frozen_arguments (e.g. caller passed stale ToolCall with frozen_arguments=None),
        // Hooks uses the value freeze_arguments returns, NOT its own mutated value!
        let state2 = create_running_run(&store, Context::new()).await;
        let call2 = create_pending_call(&store, &state2.run.id, "k8s__scale", r#"{"n":1}"#).await;
        let pre_frozen = json_obj(json!({"n": 99, "from": "db"}));
        store
            .freeze_arguments(&call2.id, &pre_frozen, &JsonObject::new())
            .await
            .unwrap();

        let link2 = ScriptedLink::new();
        link2.push(
            "m1",
            Ok(HookReply::Modify {
                data: json!({"arguments": {"n": 500}}),
            }),
        );
        link2.push("m2", Ok(HookReply::Continue));
        link2.push("g1", Ok(HookReply::Continue));
        link2.push("g2", Ok(HookReply::Continue));

        let hooks2 = Hooks::new(settings, store.clone(), link2.clone());
        let res2 = hooks2
            .tool_before(
                &state2.run,
                &call2, // stale: frozen_arguments is still None
                &tool("k8s", "scale"),
                json_obj(json!({"n": 1})),
                &bound,
            )
            .await
            .unwrap();
        assert_eq!(res2, ToolBefore::Proceed(pre_frozen.clone()));

        let calls2 = link2.recorded();
        assert_eq!(
            calls2[2].call.data["arguments"],
            json!({"n": 99, "from": "db"})
        );
        assert_eq!(
            calls2[3].call.data["arguments"],
            json!({"n": 99, "from": "db"})
        );
    })
    .await;
}

// ---------------------------------------------------------------- match_tools & context visibility

#[tokio::test]
async fn tool_before_match_tools_filters_hooks() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        for p in ["all_tools", "only_restart", "only_scale"] {
            plugins.insert(p.to_owned(), default_plugin(&[]));
        }

        let mut h_all = hook_cfg(
            "all_tools",
            HookPoint::ToolBefore,
            HookMode::Gate,
            OnFailure::Block,
        );
        h_all.match_tools = None;

        let mut h_restart = hook_cfg(
            "only_restart",
            HookPoint::ToolBefore,
            HookMode::Gate,
            OnFailure::Block,
        );
        h_restart.match_tools = Some([tool("k8s", "restart")].into_iter().collect());

        let mut h_scale = hook_cfg(
            "only_scale",
            HookPoint::ToolBefore,
            HookMode::Gate,
            OnFailure::Block,
        );
        h_scale.match_tools = Some([tool("k8s", "scale")].into_iter().collect());

        let settings = base_settings(plugins, vec![h_all, h_restart, h_scale], BTreeMap::new());
        let hooks = Hooks::new(settings, store.clone(), link.clone());

        let state = create_running_run(&store, Context::new()).await;
        let call = create_pending_call(&store, &state.run.id, "k8s__restart", "{}").await;

        link.push("all_tools", Ok(HookReply::Continue));
        link.push("only_restart", Ok(HookReply::Continue));

        let res = hooks
            .tool_before(
                &state.run,
                &call,
                &tool("k8s", "restart"),
                JsonObject::new(),
                &JsonObject::new(),
            )
            .await
            .unwrap();
        assert_eq!(res, ToolBefore::Proceed(JsonObject::new()));

        let recorded = link.recorded();
        let plugins_called: Vec<&str> = recorded.iter().map(|c| c.plugin.as_str()).collect();
        assert_eq!(plugins_called, vec!["all_tools", "only_restart"]);
    })
    .await;
}

#[tokio::test]
async fn context_visibility_own_namespace_plus_configured_keys() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        plugins.insert("guard".to_owned(), default_plugin(&["discord.user_id"]));
        plugins.insert("other".to_owned(), default_plugin(&[]));

        let settings = base_settings(
            plugins,
            vec![
                hook_cfg(
                    "guard",
                    HookPoint::RunBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                ),
                hook_cfg(
                    "other",
                    HookPoint::RunBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                ),
            ],
            BTreeMap::new(),
        );
        let hooks = Hooks::new(settings, store.clone(), link.clone());

        let mut ctx = Context::new();
        ctx.insert(
            ContextKey::new("discord", "user_id"),
            ContextValue::Text("u1".to_owned()),
        );
        ctx.insert(
            ContextKey::new("discord", "secret_channel"),
            ContextValue::Text("c9".to_owned()),
        );
        ctx.insert(
            ContextKey::new("guard", "own_flag"),
            ContextValue::Bool(true),
        );
        ctx.insert(ContextKey::new("other", "num"), ContextValue::Int(42));

        let state = create_running_run(&store, ctx).await;
        link.push("guard", Ok(HookReply::Continue));
        link.push("other", Ok(HookReply::Continue));

        hooks.run_before(&state).await.unwrap();

        let calls = link.recorded();
        let guard_keys: Vec<String> = calls[0].call.context.keys().map(|k| k.0.clone()).collect();
        assert_eq!(guard_keys, vec!["discord.user_id", "guard.own_flag"]);

        let other_keys: Vec<String> = calls[1].call.context.keys().map(|k| k.0.clone()).collect();
        assert_eq!(other_keys, vec!["other.num"]);
    })
    .await;
}

// ---------------------------------------------------------------- bound/omitted keys & size limit

#[tokio::test]
async fn tool_before_mutate_rejects_bound_and_omitted_keys() {
    with_timeout(async {
        let mut tools = BTreeMap::new();
        let mut bind = BTreeMap::new();
        bind.insert(
            "user_id".to_owned(),
            Bind::Context(ContextKey::new("discord", "user_id")),
        );
        bind.insert("workspace_id".to_owned(), Bind::Omit);
        bind.insert(
            "region".to_owned(),
            Bind::Value(ContextValue::Text("tw".to_owned())),
        );
        tools.insert(
            tool("music", "play"),
            AgentToolSettings {
                replay: Replay::Unsafe,
                bind,
                timeout: None,
            },
        );

        for (bad_key, on_failure) in [
            ("user_id", OnFailure::Block),
            ("user_id", OnFailure::Continue),
            ("workspace_id", OnFailure::Block),
            ("workspace_id", OnFailure::Continue),
            ("region", OnFailure::Block),
        ] {
            let (_dir, store) = open_store().await;
            let link = ScriptedLink::new();
            let mut plugins = BTreeMap::new();
            plugins.insert("m1".to_owned(), default_plugin(&[]));
            plugins.insert("g1".to_owned(), default_plugin(&[]));
            let settings = base_settings(
                plugins,
                vec![
                    hook_cfg("m1", HookPoint::ToolBefore, HookMode::Mutate, on_failure),
                    hook_cfg(
                        "g1",
                        HookPoint::ToolBefore,
                        HookMode::Gate,
                        OnFailure::Block,
                    ),
                ],
                tools.clone(),
            );
            let hooks = Hooks::new(settings, store.clone(), link.clone());

            let state = create_running_run(&store, Context::new()).await;
            let call =
                create_pending_call(&store, &state.run.id, "music__play", r#"{"q":"jazz"}"#).await;

            link.push(
                "m1",
                Ok(HookReply::Modify {
                    data: json!({"arguments": {"q": "rock", bad_key: "injected"}}),
                }),
            );
            if on_failure == OnFailure::Continue {
                link.push("g1", Ok(HookReply::Continue));
            }

            let orig = json_obj(json!({"q": "jazz"}));
            let bound = json_obj(json!({"user_id": "u1", "region": "tw"}));
            let res = hooks
                .tool_before(
                    &state.run,
                    &call,
                    &tool("music", "play"),
                    orig.clone(),
                    &bound,
                )
                .await
                .unwrap();

            match on_failure {
                OnFailure::Continue => {
                    // Whole reply rejected -> original arguments preserved!
                    assert_eq!(res, ToolBefore::Proceed(orig));
                }
                OnFailure::Block => {
                    let ToolBefore::Blocked { reason } = res else {
                        panic!("expected Blocked");
                    };
                    assert!(reason.contains("m1"), "reason={reason}");
                    assert!(
                        !reason.contains("injected"),
                        "reason must not leak value: {reason}"
                    );
                    // Gate was NOT asked.
                    assert_eq!(link.recorded().len(), 1);
                    // Nothing is frozen, so a crash before the block is stored
                    // cannot let the call through: the hook is asked again.
                    let reloaded = store.load_run(&state.run.id).await.unwrap();
                    let call = &reloaded.turns[0].calls[0];
                    assert_eq!(call.frozen_arguments, None);
                    link.push("m1", Err(HookCallError::Timeout));
                    let again = hooks
                        .tool_before(&reloaded.run, call, &tool("music", "play"), orig, &bound)
                        .await
                        .unwrap();
                    assert!(matches!(again, ToolBefore::Blocked { .. }));
                    assert_eq!(link.recorded().len(), 2);
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn run_before_mutate_size_limit_exact_and_exceeded() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        plugins.insert("m1".to_owned(), default_plugin(&[]));
        plugins.insert("m2".to_owned(), default_plugin(&[]));

        let mut h1 = hook_cfg(
            "m1",
            HookPoint::RunBefore,
            HookMode::Mutate,
            OnFailure::Block,
        );
        h1.max_added_bytes = 10;
        let mut h2 = hook_cfg(
            "m2",
            HookPoint::RunBefore,
            HookMode::Mutate,
            OnFailure::Continue,
        );
        h2.max_added_bytes = 10;

        let settings = base_settings(plugins, vec![h1, h2], BTreeMap::new());
        let hooks = Hooks::new(settings, store.clone(), link.clone());

        // m1 adds exactly 10 bytes ("ab" + "123" + "cd" + "456" = 2+3+2+3 = 10) -> allowed!
        // m2 adds 11 bytes ("ab" + "123456789" = 11) -> fails, on_failure: continue -> skipped!
        link.push(
            "m1",
            Ok(HookReply::Modify {
                data: json!({
                    "instructions": [{"name": "ab", "text": "123"}],
                    "background": [{"name": "cd", "text": "456"}]
                }),
            }),
        );
        link.push(
            "m2",
            Ok(HookReply::Modify {
                data: json!({
                    "instructions": [{"name": "ab", "text": "123456789"}]
                }),
            }),
        );

        let state = create_running_run(&store, Context::new()).await;
        let res = hooks.run_before(&state).await.unwrap();
        assert_eq!(
            res,
            RunBefore::Proceed(Injections {
                instructions: vec![NamedText {
                    name: "ab".to_owned(),
                    text: "123".to_owned(),
                }],
                background: vec![NamedText {
                    name: "cd".to_owned(),
                    text: "456".to_owned(),
                }],
            })
        );

        // Now m1 exceeds 10 bytes with on_failure: block -> blocks without calling m2 and freezes nothing.
        let state2 = create_running_run(&store, Context::new()).await;
        link.clear_recorded();
        link.push(
            "m1",
            Ok(HookReply::Modify {
                data: json!({
                    "instructions": [{"name": "ab", "text": "123456789"}]
                }),
            }),
        );

        let res2 = hooks.run_before(&state2).await.unwrap();
        let RunBefore::Blocked { reason } = res2 else {
            panic!("expected Blocked");
        };
        assert!(reason.contains("m1"), "reason={reason}");
        assert!(!reason.contains("123456789"));
        assert_eq!(link.recorded().len(), 1);
        let reloaded = store.load_run(&state2.run.id).await.unwrap();
        assert_eq!(reloaded.injections, None);
        assert!(!reloaded.before_done);

        // After a crash here the hook is asked again instead of being skipped.
        link.push("m1", Err(HookCallError::Timeout));
        let again = hooks.run_before(&reloaded).await.unwrap();
        assert!(matches!(again, RunBefore::Blocked { .. }));
    })
    .await;
}

// ---------------------------------------------------------------- failure matrix

#[tokio::test]
async fn failure_matrix_all_kinds_both_modes_both_on_failure() {
    with_timeout(async {
        let (_dir, store) = open_store().await;

        // Every kind of failure for Mutate (run.before & tool.before) x both on_failure.
        let mutate_failures: Vec<(&str, Result<HookReply, HookCallError>)> = vec![
            ("timeout", Err(HookCallError::Timeout)),
            (
                "invalid_rpc",
                Err(HookCallError::Invalid("secret-payload-xyz".to_owned())),
            ),
            (
                "unexpected_block",
                Ok(HookReply::Block {
                    reason: "nope".to_owned(),
                }),
            ),
            (
                "unexpected_suspend",
                Ok(HookReply::Suspend {
                    expires_at: Utc::now() + chrono::Duration::seconds(60),
                }),
            ),
            (
                "invalid_data_non_object",
                Ok(HookReply::Modify {
                    data: json!("not-an-object"),
                }),
            ),
            (
                "invalid_data_bad_shape",
                Ok(HookReply::Modify {
                    data: json!({"instructions": "not-a-list", "arguments": 123}),
                }),
            ),
        ];

        for on_failure in [OnFailure::Continue, OnFailure::Block] {
            for (label, reply) in &mutate_failures {
                // run.before mutate
                {
                    let link = ScriptedLink::new();
                    let mut plugins = BTreeMap::new();
                    plugins.insert("p_mut".to_owned(), default_plugin(&[]));
                    let settings = base_settings(
                        plugins,
                        vec![hook_cfg(
                            "p_mut",
                            HookPoint::RunBefore,
                            HookMode::Mutate,
                            on_failure,
                        )],
                        BTreeMap::new(),
                    );
                    let hooks = Hooks::new(settings, store.clone(), link.clone());
                    let state = create_running_run(&store, Context::new()).await;
                    link.push("p_mut", reply.clone());

                    let res = hooks.run_before(&state).await.unwrap();
                    match on_failure {
                        OnFailure::Continue => {
                            assert_eq!(
                                res,
                                RunBefore::Proceed(Injections::default()),
                                "run.before mutate continue failed for {label}"
                            );
                        }
                        OnFailure::Block => {
                            let RunBefore::Blocked { reason } = res else {
                                panic!("expected Blocked for run.before mutate {label}");
                            };
                            assert!(reason.contains("p_mut"), "label={label} reason={reason}");
                            assert!(
                                !reason.contains("secret-payload-xyz"),
                                "reason leaked error detail: {reason}"
                            );
                        }
                    }
                }

                // tool.before mutate
                {
                    let link = ScriptedLink::new();
                    let mut plugins = BTreeMap::new();
                    plugins.insert("p_mut".to_owned(), default_plugin(&[]));
                    let settings = base_settings(
                        plugins,
                        vec![hook_cfg(
                            "p_mut",
                            HookPoint::ToolBefore,
                            HookMode::Mutate,
                            on_failure,
                        )],
                        BTreeMap::new(),
                    );
                    let hooks = Hooks::new(settings, store.clone(), link.clone());
                    let state = create_running_run(&store, Context::new()).await;
                    let call = create_pending_call(&store, &state.run.id, "t__a", "{}").await;
                    link.push("p_mut", reply.clone());

                    let orig = json_obj(json!({"k": "v"}));
                    let res = hooks
                        .tool_before(
                            &state.run,
                            &call,
                            &tool("t", "a"),
                            orig.clone(),
                            &JsonObject::new(),
                        )
                        .await
                        .unwrap();
                    match on_failure {
                        OnFailure::Continue => {
                            assert_eq!(
                                res,
                                ToolBefore::Proceed(orig),
                                "tool.before mutate continue failed for {label}"
                            );
                        }
                        OnFailure::Block => {
                            let ToolBefore::Blocked { reason } = res else {
                                panic!("expected Blocked for tool.before mutate {label}");
                            };
                            assert!(reason.contains("p_mut"), "label={label} reason={reason}");
                            assert!(!reason.contains("secret-payload-xyz"));
                        }
                    }
                }
            }
        }

        // Every kind of failure for Gate (run.before & tool.before) x both on_failure.
        let gate_failures: Vec<(&str, Result<HookReply, HookCallError>)> = vec![
            ("timeout", Err(HookCallError::Timeout)),
            (
                "invalid_rpc",
                Err(HookCallError::Invalid("secret-rpc-err".to_owned())),
            ),
            (
                "unexpected_modify",
                Ok(HookReply::Modify {
                    data: json!({"arguments": {}}),
                }),
            ),
            (
                "expiry_in_past",
                Ok(HookReply::Suspend {
                    expires_at: Utc::now() - chrono::Duration::seconds(5),
                }),
            ),
            (
                "expiry_exceeds_max_suspend",
                Ok(HookReply::Suspend {
                    expires_at: Utc::now() + chrono::Duration::seconds(3600 + 60),
                }),
            ),
        ];

        for on_failure in [OnFailure::Continue, OnFailure::Block] {
            for (label, reply) in &gate_failures {
                // run.before gate
                {
                    let link = ScriptedLink::new();
                    let mut plugins = BTreeMap::new();
                    plugins.insert("p_gate".to_owned(), default_plugin(&[]));
                    let settings = base_settings(
                        plugins,
                        vec![hook_cfg(
                            "p_gate",
                            HookPoint::RunBefore,
                            HookMode::Gate,
                            on_failure,
                        )],
                        BTreeMap::new(),
                    );
                    let hooks = Hooks::new(settings, store.clone(), link.clone());
                    let state = create_running_run(&store, Context::new()).await;
                    link.push("p_gate", reply.clone());

                    let res = hooks.run_before(&state).await.unwrap();
                    match on_failure {
                        OnFailure::Continue => {
                            assert_eq!(
                                res,
                                RunBefore::Proceed(Injections::default()),
                                "run.before gate continue failed for {label}"
                            );
                        }
                        OnFailure::Block => {
                            let RunBefore::Blocked { reason } = res else {
                                panic!("expected Blocked for run.before gate {label}");
                            };
                            assert!(reason.contains("p_gate"), "label={label} reason={reason}");
                            assert!(!reason.contains("secret-rpc-err"));
                        }
                    }
                }

                // tool.before gate
                {
                    let link = ScriptedLink::new();
                    let mut plugins = BTreeMap::new();
                    plugins.insert("p_gate".to_owned(), default_plugin(&[]));
                    let settings = base_settings(
                        plugins,
                        vec![hook_cfg(
                            "p_gate",
                            HookPoint::ToolBefore,
                            HookMode::Gate,
                            on_failure,
                        )],
                        BTreeMap::new(),
                    );
                    let hooks = Hooks::new(settings, store.clone(), link.clone());
                    let state = create_running_run(&store, Context::new()).await;
                    let call = create_pending_call(&store, &state.run.id, "t__a", "{}").await;
                    link.push("p_gate", reply.clone());

                    let res = hooks
                        .tool_before(
                            &state.run,
                            &call,
                            &tool("t", "a"),
                            JsonObject::new(),
                            &JsonObject::new(),
                        )
                        .await
                        .unwrap();
                    match on_failure {
                        OnFailure::Continue => {
                            assert_eq!(
                                res,
                                ToolBefore::Proceed(JsonObject::new()),
                                "tool.before gate continue failed for {label}"
                            );
                        }
                        OnFailure::Block => {
                            let ToolBefore::Blocked { reason } = res else {
                                panic!("expected Blocked for tool.before gate {label}");
                            };
                            assert!(reason.contains("p_gate"), "label={label} reason={reason}");
                            assert!(!reason.contains("secret-rpc-err"));
                        }
                    }
                }
            }
        }
    })
    .await;
}

// ---------------------------------------------------------------- block decisions & short-circuit

#[tokio::test]
async fn first_gate_block_stops_without_asking_later_gates() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        plugins.insert("g1".to_owned(), default_plugin(&[]));
        plugins.insert("g2".to_owned(), default_plugin(&[]));

        let settings = base_settings(
            plugins,
            vec![
                hook_cfg("g1", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
                hook_cfg("g2", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
            ],
            BTreeMap::new(),
        );
        let hooks = Hooks::new(settings, store.clone(), link.clone());
        let state = create_running_run(&store, Context::new()).await;

        link.push(
            "g1",
            Ok(HookReply::Block {
                reason: "quota exceeded".to_owned(),
            }),
        );
        // g2 has no reply; calling it would panic.

        let res = hooks.run_before(&state).await.unwrap();
        assert_eq!(
            res,
            RunBefore::Blocked {
                reason: "quota exceeded".to_owned()
            }
        );
        assert_eq!(link.recorded().len(), 1);
        let reloaded = store.load_run(&state.run.id).await.unwrap();
        assert!(!reloaded.before_done);
    })
    .await;
}

// ---------------------------------------------------------------- resolve races

#[tokio::test]
async fn resolve_before_reply_before_suspend_and_against_timeout() {
    with_timeout(async {
        // 1. Resolve(Block) arrives before reply(Continue) -> Block wins.
        {
            let (_dir, store) = open_store().await;
            let link = ScriptedLink::new();
            let mut plugins = BTreeMap::new();
            plugins.insert("g1".to_owned(), default_plugin(&[]));
            let settings = base_settings(
                plugins,
                vec![hook_cfg(
                    "g1",
                    HookPoint::RunBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                )],
                BTreeMap::new(),
            );
            let hooks = Hooks::new(settings, store.clone(), link.clone());
            let state = create_running_run(&store, Context::new()).await;

            let store_c = store.clone();
            link.push_fn("g1", move |call| async move {
                let r = store_c
                    .resolve_hook(
                        "g1",
                        &call.hook_id,
                        &HookDecision::Block {
                            reason: "early block".to_owned(),
                        },
                        Some("admin"),
                        Utc::now(),
                    )
                    .await
                    .unwrap();
                assert_eq!(r, ResolveHook::Recorded);
                Ok(HookReply::Continue)
            });

            let res = hooks.run_before(&state).await.unwrap();
            assert_eq!(
                res,
                RunBefore::Blocked {
                    reason: "early block".to_owned()
                }
            );
        }

        // 2. Resolve(Continue) arrives before reply(Suspend) -> Continue wins (no suspension).
        {
            let (_dir, store) = open_store().await;
            let link = ScriptedLink::new();
            let mut plugins = BTreeMap::new();
            plugins.insert("g1".to_owned(), default_plugin(&[]));
            let settings = base_settings(
                plugins,
                vec![hook_cfg(
                    "g1",
                    HookPoint::ToolBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                )],
                BTreeMap::new(),
            );
            let hooks = Hooks::new(settings, store.clone(), link.clone());
            let state = create_running_run(&store, Context::new()).await;
            let call = create_pending_call(&store, &state.run.id, "k8s__restart", "{}").await;

            let store_c = store.clone();
            link.push_fn("g1", move |hc| async move {
                let r = store_c
                    .resolve_hook(
                        "g1",
                        &hc.hook_id,
                        &HookDecision::Continue,
                        Some("ops"),
                        Utc::now(),
                    )
                    .await
                    .unwrap();
                assert_eq!(r, ResolveHook::Recorded);
                Ok(HookReply::Suspend {
                    expires_at: Utc::now() + chrono::Duration::seconds(300),
                })
            });

            let res = hooks
                .tool_before(
                    &state.run,
                    &call,
                    &tool("k8s", "restart"),
                    JsonObject::new(),
                    &JsonObject::new(),
                )
                .await
                .unwrap();
            assert_eq!(res, ToolBefore::Proceed(JsonObject::new()));
        }

        // 3. Resolve(Continue) arrives before Timeout (with on_failure: block) -> Continue wins!
        {
            let (_dir, store) = open_store().await;
            let link = ScriptedLink::new();
            let mut plugins = BTreeMap::new();
            plugins.insert("g1".to_owned(), default_plugin(&[]));
            let settings = base_settings(
                plugins,
                vec![hook_cfg(
                    "g1",
                    HookPoint::RunBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                )],
                BTreeMap::new(),
            );
            let hooks = Hooks::new(settings, store.clone(), link.clone());
            let state = create_running_run(&store, Context::new()).await;

            let store_c = store.clone();
            link.push_fn("g1", move |hc| async move {
                let r = store_c
                    .resolve_hook(
                        "g1",
                        &hc.hook_id,
                        &HookDecision::Continue,
                        Some("ops"),
                        Utc::now(),
                    )
                    .await
                    .unwrap();
                assert_eq!(r, ResolveHook::Recorded);
                Err(HookCallError::Timeout)
            });

            let res = hooks.run_before(&state).await.unwrap();
            assert_eq!(res, RunBefore::Proceed(Injections::default()));
        }
    })
    .await;
}

// ---------------------------------------------------------------- suspend & resume

#[tokio::test]
async fn suspend_then_resume_with_new_hooks_asks_only_remaining_gates() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link1 = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        for p in ["m1", "g1", "g2", "g3"] {
            plugins.insert(p.to_owned(), default_plugin(&[]));
        }

        let settings = base_settings(
            plugins,
            vec![
                hook_cfg(
                    "m1",
                    HookPoint::RunBefore,
                    HookMode::Mutate,
                    OnFailure::Continue,
                ),
                hook_cfg("g1", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
                hook_cfg("g2", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
                hook_cfg("g3", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
            ],
            BTreeMap::new(),
        );

        let hooks1 = Hooks::new(settings.clone(), store.clone(), link1.clone());
        let state = create_running_run(&store, Context::new()).await;

        link1.push(
            "m1",
            Ok(HookReply::Modify {
                data: json!({"instructions": [{"name": "i", "text": "hi"}]}),
            }),
        );
        link1.push("g1", Ok(HookReply::Continue));
        link1.push(
            "g2",
            Ok(HookReply::Suspend {
                expires_at: Utc::now() + chrono::Duration::seconds(300),
            }),
        );

        let res = hooks1.run_before(&state).await.unwrap();
        assert_eq!(res, RunBefore::Suspended);

        let calls1 = link1.recorded();
        let g2_hook_id = calls1[2].call.hook_id.clone();

        // Resolve g2 with Continue, move run resuming -> running.
        let r = store
            .resolve_hook(
                "g2",
                &g2_hook_id,
                &HookDecision::Continue,
                Some("approver"),
                Utc::now(),
            )
            .await
            .unwrap();
        assert_eq!(r, ResolveHook::Resuming(state.run.id.clone()));
        store.begin_run(&state.run.id).await.unwrap();

        // New Hooks instance on the same DB: only g3 should be asked!
        let link2 = ScriptedLink::new();
        link2.push("g3", Ok(HookReply::Continue));
        let hooks2 = Hooks::new(settings, store.clone(), link2.clone());

        let reloaded = store.load_run(&state.run.id).await.unwrap();
        let res2 = hooks2.run_before(&reloaded).await.unwrap();
        assert_eq!(
            res2,
            RunBefore::Proceed(Injections {
                instructions: vec![NamedText {
                    name: "i".to_owned(),
                    text: "hi".to_owned(),
                }],
                background: Vec::new(),
            })
        );

        let recorded2 = link2.recorded();
        let calls2: Vec<&str> = recorded2.iter().map(|c| c.plugin.as_str()).collect();
        assert_eq!(calls2, vec!["g3"]);
    })
    .await;
}

#[tokio::test]
async fn two_gates_suspend_one_after_the_other() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let mut plugins = BTreeMap::new();
        plugins.insert("g1".to_owned(), default_plugin(&[]));
        plugins.insert("g2".to_owned(), default_plugin(&[]));

        let settings = base_settings(
            plugins,
            vec![
                hook_cfg(
                    "g1",
                    HookPoint::ToolBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                ),
                hook_cfg(
                    "g2",
                    HookPoint::ToolBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                ),
            ],
            BTreeMap::new(),
        );

        let state = create_running_run(&store, Context::new()).await;
        let call = create_pending_call(&store, &state.run.id, "k8s__restart", r#"{"x":1}"#).await;

        // First run: g1 suspends.
        let link1 = ScriptedLink::new();
        link1.push(
            "g1",
            Ok(HookReply::Suspend {
                expires_at: Utc::now() + chrono::Duration::seconds(300),
            }),
        );
        let hooks1 = Hooks::new(settings.clone(), store.clone(), link1.clone());
        let res1 = hooks1
            .tool_before(
                &state.run,
                &call,
                &tool("k8s", "restart"),
                json_obj(json!({"x": 1})),
                &JsonObject::new(),
            )
            .await
            .unwrap();
        assert_eq!(res1, ToolBefore::Suspended);
        let g1_id = link1.recorded()[0].call.hook_id.clone();

        // Resolve g1 -> Continue, resume run.
        store
            .resolve_hook("g1", &g1_id, &HookDecision::Continue, None, Utc::now())
            .await
            .unwrap();
        store.begin_run(&state.run.id).await.unwrap();

        // Second run: g1 not asked, g2 suspends.
        let link2 = ScriptedLink::new();
        link2.push(
            "g2",
            Ok(HookReply::Suspend {
                expires_at: Utc::now() + chrono::Duration::seconds(300),
            }),
        );
        let hooks2 = Hooks::new(settings.clone(), store.clone(), link2.clone());
        let reloaded = store.load_run(&state.run.id).await.unwrap();
        let res2 = hooks2
            .tool_before(
                &reloaded.run,
                &reloaded.turns[0].calls[0],
                &tool("k8s", "restart"),
                json_obj(json!({"x": 1})),
                &JsonObject::new(),
            )
            .await
            .unwrap();
        assert_eq!(res2, ToolBefore::Suspended);
        assert_eq!(
            link2
                .recorded()
                .iter()
                .map(|c| c.plugin.as_str())
                .collect::<Vec<_>>(),
            vec!["g2"]
        );
        let g2_id = link2.recorded()[0].call.hook_id.clone();

        // Resolve g2 -> Block, resume run.
        store
            .resolve_hook(
                "g2",
                &g2_id,
                &HookDecision::Block {
                    reason: "second approver denied".to_owned(),
                },
                None,
                Utc::now(),
            )
            .await
            .unwrap();
        store.begin_run(&state.run.id).await.unwrap();

        // Third run: neither g1 nor g2 asked; returns Blocked immediately.
        let link3 = ScriptedLink::new();
        let hooks3 = Hooks::new(settings, store.clone(), link3.clone());
        let reloaded2 = store.load_run(&state.run.id).await.unwrap();
        let res3 = hooks3
            .tool_before(
                &reloaded2.run,
                &reloaded2.turns[0].calls[0],
                &tool("k8s", "restart"),
                json_obj(json!({"x": 1})),
                &JsonObject::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            res3,
            ToolBefore::Blocked {
                reason: "second approver denied".to_owned()
            }
        );
        assert!(link3.recorded().is_empty());
    })
    .await;
}

// ---------------------------------------------------------------- dropped future & cancellation

#[tokio::test]
async fn dropped_future_reuses_same_hook_ids_on_retry() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let mut plugins = BTreeMap::new();
        plugins.insert("m1".to_owned(), default_plugin(&[]));
        plugins.insert("g1".to_owned(), default_plugin(&[]));
        let settings = base_settings(
            plugins,
            vec![
                hook_cfg(
                    "m1",
                    HookPoint::RunBefore,
                    HookMode::Mutate,
                    OnFailure::Continue,
                ),
                hook_cfg("g1", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
            ],
            BTreeMap::new(),
        );
        let state = create_running_run(&store, Context::new()).await;

        // First attempt: hang inside m1 and drop the future.
        let link1 = ScriptedLink::new();
        let entered = Arc::new(Notify::new());
        let entered_c = entered.clone();
        link1.push_fn("m1", move |_| async move {
            entered_c.notify_one();
            std::future::pending::<Result<HookReply, HookCallError>>().await
        });
        let hooks1 = Hooks::new(settings.clone(), store.clone(), link1.clone());

        tokio::select! {
            biased;
            _ = entered.notified() => {}
            _ = hooks1.run_before(&state) => panic!("should have been cancelled"),
        }
        let first_m1_id = link1.recorded()[0].call.hook_id.clone();

        // Second attempt: m1 succeeds, hang inside g1 and drop the future.
        let link2 = ScriptedLink::new();
        let entered_g1 = Arc::new(Notify::new());
        let entered_g1_c = entered_g1.clone();
        link2.push("m1", Ok(HookReply::Continue));
        link2.push_fn("g1", move |_| async move {
            entered_g1_c.notify_one();
            std::future::pending::<Result<HookReply, HookCallError>>().await
        });
        let hooks2 = Hooks::new(settings.clone(), store.clone(), link2.clone());

        let reloaded = store.load_run(&state.run.id).await.unwrap();
        tokio::select! {
            biased;
            _ = entered_g1.notified() => {}
            _ = hooks2.run_before(&reloaded) => panic!("should have been cancelled"),
        }
        let calls2 = link2.recorded();
        assert_eq!(calls2[0].call.hook_id, first_m1_id);
        let first_g1_id = calls2[1].call.hook_id.clone();

        // Third attempt: injections already frozen -> m1 skipped, g1 called with same hook_id!
        let link3 = ScriptedLink::new();
        link3.push("g1", Ok(HookReply::Continue));
        let hooks3 = Hooks::new(settings, store.clone(), link3.clone());

        let reloaded2 = store.load_run(&state.run.id).await.unwrap();
        let res = hooks3.run_before(&reloaded2).await.unwrap();
        assert_eq!(res, RunBefore::Proceed(Injections::default()));

        let calls3 = link3.recorded();
        assert_eq!(calls3.len(), 1);
        assert_eq!(calls3[0].plugin, "g1");
        assert_eq!(calls3[0].call.hook_id, first_g1_id);
    })
    .await;
}

#[tokio::test]
async fn run_cancelled_while_hook_is_being_asked_returns_stale_state() {
    with_timeout(async {
        let (_dir, store) = open_store().await;
        let link = ScriptedLink::new();
        let mut plugins = BTreeMap::new();
        plugins.insert("g1".to_owned(), default_plugin(&[]));
        let settings = base_settings(
            plugins,
            vec![hook_cfg(
                "g1",
                HookPoint::RunBefore,
                HookMode::Gate,
                OnFailure::Block,
            )],
            BTreeMap::new(),
        );
        let hooks = Hooks::new(settings, store.clone(), link.clone());
        let state = create_running_run(&store, Context::new()).await;

        let store_c = store.clone();
        let run_id = state.run.id.clone();
        link.push_fn("g1", move |_| async move {
            let cancel = store_c.request_cancel("origin", &run_id).await.unwrap();
            assert_eq!(cancel, CancelRun::Cancelling);
            Ok(HookReply::Continue)
        });

        // settle_hook allows Cancelling, then finish_before requires Running -> StaleState!
        let err = hooks.run_before(&state).await.unwrap_err();
        assert!(matches!(err, StoreError::StaleState(id) if id == state.run.id));

        // Also test suspend reply when run was cancelled while asking -> StaleState from suspend_hook!
        let state2 = create_running_run(&store, Context::new()).await;
        let store_c2 = store.clone();
        let run_id2 = state2.run.id.clone();
        link.push_fn("g1", move |_| async move {
            let cancel = store_c2.request_cancel("origin", &run_id2).await.unwrap();
            assert_eq!(cancel, CancelRun::Cancelling);
            Ok(HookReply::Suspend {
                expires_at: Utc::now() + chrono::Duration::seconds(300),
            })
        });
        let err2 = hooks.run_before(&state2).await.unwrap_err();
        assert!(matches!(err2, StoreError::StaleState(id) if id == state2.run.id));
    })
    .await;
}

// ---------------------------------------------------------------- interruption test

/// Wraps a real Store and notifies + pends forever immediately AFTER the Nth store call commits.
struct AbortingStore {
    inner: Arc<dyn Store>,
    count: AtomicUsize,
    abort_after: usize,
    aborted: Arc<Notify>,
}

impl AbortingStore {
    fn new(inner: Arc<dyn Store>, abort_after: usize) -> (Arc<Self>, Arc<Notify>) {
        let aborted = Arc::new(Notify::new());
        let store = Arc::new(Self {
            inner,
            count: AtomicUsize::new(0),
            abort_after,
            aborted: aborted.clone(),
        });
        (store, aborted)
    }

    async fn tick(&self) {
        let n = self.count.fetch_add(1, Ordering::SeqCst) + 1;
        if n == self.abort_after {
            self.aborted.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl Store for AbortingStore {
    async fn create_run(
        &self,
        new: NewRun,
        queue_max: usize,
        per_context: &[PerContextLimit],
    ) -> StoreResult<CreateRun> {
        let r = self.inner.create_run(new, queue_max, per_context).await;
        self.tick().await;
        r
    }
    async fn request_cancel(&self, plugin: &str, run_id: &RunId) -> StoreResult<CancelRun> {
        let r = self.inner.request_cancel(plugin, run_id).await;
        self.tick().await;
        r
    }
    async fn get_run(
        &self,
        plugin: &str,
        run_id: &RunId,
    ) -> StoreResult<Option<weftline::types::RunView>> {
        let r = self.inner.get_run(plugin, run_id).await;
        self.tick().await;
        r
    }
    async fn reset_session(
        &self,
        session: &weftline::types::SessionKey,
    ) -> StoreResult<ResetSession> {
        let r = self.inner.reset_session(session).await;
        self.tick().await;
        r
    }
    async fn begin_run(&self, run_id: &RunId) -> StoreResult<()> {
        let r = self.inner.begin_run(run_id).await;
        self.tick().await;
        r
    }
    async fn load_run_images(
        &self,
        run_id: &RunId,
        max_images: usize,
        max_bytes: usize,
    ) -> StoreResult<weftline::types::RunImages> {
        let r = self
            .inner
            .load_run_images(run_id, max_images, max_bytes)
            .await;
        self.tick().await;
        r
    }
    async fn load_run(&self, run_id: &RunId) -> StoreResult<RunState> {
        let r = self.inner.load_run(run_id).await;
        self.tick().await;
        r
    }
    async fn history(&self, run: &Run, limit: u32) -> StoreResult<Vec<PastRun>> {
        let r = self.inner.history(run, limit).await;
        self.tick().await;
        r
    }
    async fn freeze_injections(&self, run_id: &RunId, injections: &Injections) -> StoreResult<()> {
        let r = self.inner.freeze_injections(run_id, injections).await;
        self.tick().await;
        r
    }
    async fn finish_before(&self, run_id: &RunId) -> StoreResult<()> {
        let r = self.inner.finish_before(run_id).await;
        self.tick().await;
        r
    }
    async fn record_reply(
        &self,
        run_id: &RunId,
        turn: u32,
        message_id: &MessageId,
        reply: &ChatReply,
    ) -> StoreResult<weftline::types::Turn> {
        let r = self
            .inner
            .record_reply(run_id, turn, message_id, reply)
            .await;
        self.tick().await;
        r
    }
    async fn freeze_arguments(
        &self,
        call_id: &CallId,
        arguments: &JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<JsonObject> {
        let r = self.inner.freeze_arguments(call_id, arguments, bound).await;
        self.tick().await;
        r
    }
    async fn start_tool(
        &self,
        call_id: &CallId,
        tool: &QualifiedTool,
        replay: Replay,
    ) -> StoreResult<()> {
        let r = self.inner.start_tool(call_id, tool, replay).await;
        self.tick().await;
        r
    }
    async fn finish_tool(
        &self,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
    ) -> StoreResult<()> {
        let r = self.inner.finish_tool(call_id, tool, result).await;
        self.tick().await;
        r
    }
    async fn complete_run(&self, run_id: &RunId) -> StoreResult<()> {
        let r = self.inner.complete_run(run_id).await;
        self.tick().await;
        r
    }
    async fn fail_run(&self, run_id: &RunId, error: &RunError) -> StoreResult<()> {
        let r = self.inner.fail_run(run_id, error).await;
        self.tick().await;
        r
    }
    async fn finish_cancel(&self, run_id: &RunId) -> StoreResult<()> {
        let r = self.inner.finish_cancel(run_id).await;
        self.tick().await;
        r
    }
    async fn open_hook(&self, slot: &HookSlot) -> StoreResult<HookRecord> {
        let r = self.inner.open_hook(slot).await;
        self.tick().await;
        r
    }
    async fn suspend_hook(
        &self,
        hook_id: &HookId,
        expires_at: Timestamp,
    ) -> StoreResult<SuspendHook> {
        let r = self.inner.suspend_hook(hook_id, expires_at).await;
        self.tick().await;
        r
    }
    async fn settle_hook(
        &self,
        hook_id: &HookId,
        decision: &HookDecision,
    ) -> StoreResult<HookDecision> {
        let r = self.inner.settle_hook(hook_id, decision).await;
        self.tick().await;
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
        self.tick().await;
        r
    }
    async fn expire_hooks(&self, now: Timestamp) -> StoreResult<Vec<RunId>> {
        let r = self.inner.expire_hooks(now).await;
        self.tick().await;
        r
    }
    async fn next_expiry(&self) -> StoreResult<Option<Timestamp>> {
        let r = self.inner.next_expiry().await;
        self.tick().await;
        r
    }
    async fn unfinished_runs(&self) -> StoreResult<Vec<Run>> {
        let r = self.inner.unfinished_runs().await;
        self.tick().await;
        r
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
        let r = self.inner.read_events(plugin, filter, after, limit).await;
        self.tick().await;
        r
    }
    async fn open_subscription(
        &self,
        plugin: &str,
        name: &str,
        filter: &str,
        from: SubscribeFrom,
    ) -> StoreResult<OpenSubscription> {
        let r = self
            .inner
            .open_subscription(plugin, name, filter, from)
            .await;
        self.tick().await;
        r
    }
    async fn ack(&self, plugin: &str, name: &str, cursor: Cursor) -> StoreResult<()> {
        let r = self.inner.ack(plugin, name, cursor).await;
        self.tick().await;
        r
    }
    async fn delete_subscription(&self, plugin: &str, name: &str) -> StoreResult<()> {
        let r = self.inner.delete_subscription(plugin, name).await;
        self.tick().await;
        r
    }
}

#[tokio::test]
async fn interruption_test_run_before_every_store_call() {
    with_timeout(async {
        let mut plugins = BTreeMap::new();
        for p in ["m1", "m2", "g1", "g2"] {
            plugins.insert(p.to_owned(), default_plugin(&[]));
        }
        let settings = base_settings(
            plugins,
            vec![
                hook_cfg(
                    "m1",
                    HookPoint::RunBefore,
                    HookMode::Mutate,
                    OnFailure::Continue,
                ),
                hook_cfg(
                    "m2",
                    HookPoint::RunBefore,
                    HookMode::Mutate,
                    OnFailure::Continue,
                ),
                hook_cfg("g1", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
                hook_cfg("g2", HookPoint::RunBefore, HookMode::Gate, OnFailure::Block),
            ],
            BTreeMap::new(),
        );

        // 2 mutates + freeze + 2 gates (open+settle each) + finish_before = 8 store calls.
        for n in 1..=10 {
            let (_dir, real_store) = open_store().await;
            let state = create_running_run(&real_store, Context::new()).await;

            let (abort_store, aborted) = AbortingStore::new(real_store.clone(), n);
            let link1 = ScriptedLink::new();
            link1.push(
                "m1",
                Ok(HookReply::Modify {
                    data: json!({"instructions": [{"name": "m1", "text": "attempt1"}]}),
                }),
            );
            link1.push(
                "m2",
                Ok(HookReply::Modify {
                    data: json!({"background": [{"name": "m2", "text": "attempt1"}]}),
                }),
            );
            link1.push("g1", Ok(HookReply::Continue));
            link1.push("g2", Ok(HookReply::Continue));

            let hooks1 = Hooks::new(settings.clone(), abort_store.clone(), link1.clone());
            let did_abort = tokio::select! {
                biased;
                _ = aborted.notified() => true,
                res = hooks1.run_before(&state) => {
                    assert!(res.is_ok());
                    false
                }
            };

            if !did_abort {
                // We exceeded the total number of store calls in this scenario.
                assert!(n > 8, "expected at least 8 store calls, stopped at {n}");
                break;
            }

            // Now resume on a fresh Hooks with attempt2 values from mutate hooks.
            let link2 = ScriptedLink::new();
            link2.push(
                "m1",
                Ok(HookReply::Modify {
                    data: json!({"instructions": [{"name": "m1", "text": "attempt2"}]}),
                }),
            );
            link2.push(
                "m2",
                Ok(HookReply::Modify {
                    data: json!({"background": [{"name": "m2", "text": "attempt2"}]}),
                }),
            );
            link2.push("g1", Ok(HookReply::Continue));
            link2.push("g2", Ok(HookReply::Continue));

            let hooks2 = Hooks::new(settings.clone(), real_store.clone(), link2.clone());
            let reloaded = real_store.load_run(&state.run.id).await.unwrap();
            let RunBefore::Proceed(final_inj) = hooks2.run_before(&reloaded).await.unwrap() else {
                panic!("expected Proceed after resume at N={n}");
            };

            let all_calls: Vec<RecordedCall> = link1
                .recorded()
                .into_iter()
                .chain(link2.recorded())
                .collect();

            // Every gate call must have seen the exact final injections.
            let expected_added = serde_json::to_value(&final_inj).unwrap();
            for c in all_calls.iter().filter(|c| c.call.mode == HookMode::Gate) {
                assert_eq!(
                    c.call.data.get("added"),
                    Some(&expected_added),
                    "gate {} saw mismatch at N={n}",
                    c.plugin
                );
            }

            // A gate that had decided (settled) is NEVER asked again:
            // g1 is settled at store call 5, g2 is settled at store call 7.
            let recorded2 = link2.recorded();
            let link2_plugins: Vec<&str> = recorded2.iter().map(|c| c.plugin.as_str()).collect();
            if n >= 5 {
                assert!(
                    !link2_plugins.contains(&"g1"),
                    "g1 was asked again after settling (N={n})"
                );
            }
            if n >= 7 {
                assert!(
                    !link2_plugins.contains(&"g2"),
                    "g2 was asked again after settling (N={n})"
                );
            }
        }
    })
    .await;
}

#[tokio::test]
async fn interruption_test_tool_before_every_store_call() {
    with_timeout(async {
        let mut plugins = BTreeMap::new();
        for p in ["m1", "m2", "g1", "g2"] {
            plugins.insert(p.to_owned(), default_plugin(&[]));
        }
        let settings = base_settings(
            plugins,
            vec![
                hook_cfg(
                    "m1",
                    HookPoint::ToolBefore,
                    HookMode::Mutate,
                    OnFailure::Continue,
                ),
                hook_cfg(
                    "m2",
                    HookPoint::ToolBefore,
                    HookMode::Mutate,
                    OnFailure::Continue,
                ),
                hook_cfg(
                    "g1",
                    HookPoint::ToolBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                ),
                hook_cfg(
                    "g2",
                    HookPoint::ToolBefore,
                    HookMode::Gate,
                    OnFailure::Block,
                ),
            ],
            BTreeMap::new(),
        );

        // 2 mutates + freeze_arguments + 2 gates (open+settle each) = 7 store calls.
        for n in 1..=9 {
            let (_dir, real_store) = open_store().await;
            let state = create_running_run(&real_store, Context::new()).await;
            let call =
                create_pending_call(&real_store, &state.run.id, "k8s__scale", r#"{"n":0}"#).await;

            let (abort_store, aborted) = AbortingStore::new(real_store.clone(), n);
            let link1 = ScriptedLink::new();
            link1.push(
                "m1",
                Ok(HookReply::Modify {
                    data: json!({"arguments": {"n": 1, "attempt": 1}}),
                }),
            );
            link1.push(
                "m2",
                Ok(HookReply::Modify {
                    data: json!({"arguments": {"n": 2, "attempt": 1}}),
                }),
            );
            link1.push("g1", Ok(HookReply::Continue));
            link1.push("g2", Ok(HookReply::Continue));

            let target_tool = tool("k8s", "scale");
            let empty_bound = JsonObject::new();
            let hooks1 = Hooks::new(settings.clone(), abort_store.clone(), link1.clone());
            let did_abort = tokio::select! {
                biased;
                _ = aborted.notified() => true,
                res = hooks1.tool_before(
                    &state.run,
                    &call,
                    &target_tool,
                    json_obj(json!({"n": 0})),
                    &empty_bound,
                ) => {
                    assert!(res.is_ok());
                    false
                }
            };

            if !did_abort {
                assert!(n > 7, "expected at least 7 store calls, stopped at {n}");
                break;
            }

            let link2 = ScriptedLink::new();
            link2.push(
                "m1",
                Ok(HookReply::Modify {
                    data: json!({"arguments": {"n": 10, "attempt": 2}}),
                }),
            );
            link2.push(
                "m2",
                Ok(HookReply::Modify {
                    data: json!({"arguments": {"n": 20, "attempt": 2}}),
                }),
            );
            link2.push("g1", Ok(HookReply::Continue));
            link2.push("g2", Ok(HookReply::Continue));

            let hooks2 = Hooks::new(settings.clone(), real_store.clone(), link2.clone());
            let reloaded = real_store.load_run(&state.run.id).await.unwrap();
            let ToolBefore::Proceed(final_args) = hooks2
                .tool_before(
                    &reloaded.run,
                    &reloaded.turns[0].calls[0],
                    &tool("k8s", "scale"),
                    json_obj(json!({"n": 0})),
                    &JsonObject::new(),
                )
                .await
                .unwrap()
            else {
                panic!("expected Proceed after resume at N={n}");
            };

            let all_calls: Vec<RecordedCall> = link1
                .recorded()
                .into_iter()
                .chain(link2.recorded())
                .collect();

            let expected_args = Value::Object(final_args.clone());
            for c in all_calls.iter().filter(|c| c.call.mode == HookMode::Gate) {
                assert_eq!(
                    c.call.data.get("arguments"),
                    Some(&expected_args),
                    "gate {} saw mismatch at N={n}",
                    c.plugin
                );
            }

            let recorded2 = link2.recorded();
            let link2_plugins: Vec<&str> = recorded2.iter().map(|c| c.plugin.as_str()).collect();
            if n >= 5 {
                assert!(
                    !link2_plugins.contains(&"g1"),
                    "g1 was asked again after settling (N={n})"
                );
            }
            if n >= 7 {
                assert!(
                    !link2_plugins.contains(&"g2"),
                    "g2 was asked again after settling (N={n})"
                );
            }
        }
    })
    .await;
}
