use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{Duration, Utc};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::Barrier;
use weftline::ports::{
    CancelRun, CreateRun, OpenSubscription, ResetSession, ResolveHook, Store, StoreError,
    SuspendHook,
};
use weftline::settings::{PerContextLimit, Replay};
use weftline::store::SqliteStore;
use weftline::types::{
    CallId, ChatReply, Context, ContextKey, ContextValue, Cursor, EventFilter, EventType,
    FailureCode, HookDecision, HookId, HookMode, HookPoint, HookSlot, HookState, Injections,
    InputPart, JsonObject, MessageId, ModelToolCall, NamedText, NewRun, QualifiedTool, Run,
    RunError, RunId, RunStatus, SessionKey, SubscribeFrom, ToolCallStatus, ToolOutcome, ToolResult,
    WhenBusy,
};

async fn open_temp_store() -> (TempDir, SqliteStore) {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("weftline.db");
    let store = SqliteStore::open(&path).await.expect("open store");
    (dir, store)
}

fn new_run(plugin: &str, agent: &str, session: Option<&str>, request_id: &str) -> NewRun {
    NewRun {
        plugin: plugin.to_owned(),
        agent: agent.to_owned(),
        session: session.map(str::to_owned),
        request_id: request_id.to_owned(),
        fingerprint: format!("fp:{plugin}:{agent}:{session:?}:{request_id}"),
        input: vec![InputPart::Text {
            text: format!("hello {request_id}"),
        }],
        context: Context::new(),
        metadata: None,
        when_busy: WhenBusy::Queue,
    }
}

async fn create_ok(store: &SqliteStore, req: NewRun) -> Run {
    match store
        .create_run(req, 200, &[], None)
        .await
        .expect("create_run")
    {
        CreateRun::Created(run) => run,
        other => panic!("expected Created, got {other:?}"),
    }
}

fn json_obj(val: Value) -> JsonObject {
    val.as_object().expect("json object").clone()
}

#[tokio::test]
async fn create_run_idempotency_conflict_busy_and_queue_limits() {
    let (_dir, store) = open_temp_store().await;

    // 1. Create a queued run with queue_max = 1.
    let mut r1 = new_run("discord", "bot", Some("s1"), "req-1");
    r1.fingerprint = "fp-A".into();
    let created = match store.create_run(r1.clone(), 1, &[], None).await.unwrap() {
        CreateRun::Created(run) => run,
        other => panic!("expected Created, got {other:?}"),
    };
    assert_eq!(created.status, RunStatus::Queued);
    assert_eq!(created.session.to_string(), "discord/s1");

    // 2. Same request_id + equal fingerprint returns Duplicate EVEN WHEN queue is full!
    let dup = store.create_run(r1.clone(), 1, &[], None).await.unwrap();
    assert_eq!(
        dup,
        CreateRun::Duplicate {
            run_id: created.id.clone(),
            status: RunStatus::Queued,
            steered: None,
        }
    );

    // 3. Same request_id + different fingerprint returns Conflict.
    let mut conflict_req = r1.clone();
    conflict_req.fingerprint = "fp-B".into();
    assert_eq!(
        store.create_run(conflict_req, 1, &[], None).await.unwrap(),
        CreateRun::Conflict
    );

    // 4. Busy rejection does NOT record request_id.
    let mut busy_req = new_run("discord", "bot", Some("s1"), "req-busy");
    busy_req.when_busy = WhenBusy::Reject;
    assert_eq!(
        store
            .create_run(busy_req.clone(), 10, &[], None)
            .await
            .unwrap(),
        CreateRun::Busy
    );

    // 5. Overloaded (queue_max = 1) does NOT record request_id.
    let overloaded_req = new_run("discord", "bot", Some("s2"), "req-overloaded");
    assert_eq!(
        store
            .create_run(overloaded_req.clone(), 1, &[], None)
            .await
            .unwrap(),
        CreateRun::Overloaded
    );

    // 6. Both rejected request_ids can be reused once conditions allow!
    store.begin_run(&created.id).await.unwrap();
    store.complete_run(&created.id).await.unwrap();

    // Now s1 is idle and queue is empty: both previously rejected request_ids succeed.
    assert!(matches!(
        store.create_run(busy_req, 10, &[], None).await.unwrap(),
        CreateRun::Created(_)
    ));
    assert!(matches!(
        store
            .create_run(overloaded_req, 10, &[], None)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // 7. Same request_id across different plugins is independent.
    let other_plugin = new_run("slack", "bot", Some("s1"), "req-1");
    assert!(matches!(
        store.create_run(other_plugin, 10, &[], None).await.unwrap(),
        CreateRun::Created(_)
    ));
}

#[tokio::test]
async fn create_run_auto_session_does_not_collide_with_plugin_sessions() {
    let (_dir, store) = open_temp_store().await;

    let r1 = create_ok(&store, new_run("discord", "bot", None, "a1")).await;
    let r2 = create_ok(&store, new_run("discord", "bot", None, "a2")).await;
    let r3 = create_ok(&store, new_run("discord", "bot", Some("manual"), "a3")).await;

    assert_ne!(r1.session, r2.session);
    assert_ne!(r1.session, r3.session);
    assert_ne!(r2.session, r3.session);
    assert_eq!(r3.session.name, "manual");
}

#[tokio::test]
async fn per_context_queued_limit_counts_only_matching_value() {
    let (_dir, store) = open_temp_store().await;
    let user_key = ContextKey::new("discord", "user_id");
    let limits = vec![PerContextLimit {
        key: user_key.clone(),
        running: 1,
        queued: 2,
    }];

    let make_user_run = |req_id: &str, user: Option<&str>| {
        let mut r = new_run("discord", "bot", None, req_id);
        if let Some(u) = user {
            r.context
                .insert(user_key.clone(), ContextValue::Text(u.to_owned()));
        }
        r
    };

    // Two queued runs for user "7" succeed.
    let u7_a = match store
        .create_run(make_user_run("u7-1", Some("7")), 100, &limits, None)
        .await
        .unwrap()
    {
        CreateRun::Created(r) => r,
        other => panic!("expected Created, got {other:?}"),
    };
    assert!(matches!(
        store
            .create_run(make_user_run("u7-2", Some("7")), 100, &limits, None)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // Third queued run for user "7" is Overloaded.
    assert_eq!(
        store
            .create_run(make_user_run("u7-3", Some("7")), 100, &limits, None)
            .await
            .unwrap(),
        CreateRun::Overloaded
    );

    // Different user "8" is NOT blocked.
    assert!(matches!(
        store
            .create_run(make_user_run("u8-1", Some("8")), 100, &limits, None)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // Run without the context key is NOT blocked.
    assert!(matches!(
        store
            .create_run(make_user_run("no-user", None), 100, &limits, None)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // Moving one of user "7"'s runs out of `queued` frees a queued slot.
    store.begin_run(&u7_a.id).await.unwrap();
    assert!(matches!(
        store
            .create_run(make_user_run("u7-3", Some("7")), 100, &limits, None)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));
}

#[tokio::test]
async fn full_agent_loop_lifecycle_events_and_stale_state() {
    let (_dir, store) = open_temp_store().await;

    let mut req = new_run("discord", "music-bot", Some("ch-1"), "req-loop");
    req.context.insert(
        ContextKey::new("discord", "user_id"),
        ContextValue::Text("secret-user-7".into()),
    );
    req.metadata = Some(json!({ "reply_to": "msg-99" }));

    let run = create_ok(&store, req).await;

    // Methods requiring `running` return StaleState while `queued`.
    assert!(matches!(
        store.freeze_injections(&run.id, &Injections::default()).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
    assert!(matches!(
        store.finish_before(&run.id).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
    assert!(matches!(
        store
            .record_reply(&run.id, 1, &MessageId::generate(), &ChatReply::default())
            .await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
    assert!(matches!(
        store.complete_run(&run.id).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
    assert!(matches!(
        store
            .fail_run(
                &run.id,
                &RunError {
                    code: FailureCode::Internal,
                    message: "boom".into()
                }
            )
            .await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
    assert!(matches!(
        store.finish_cancel(&run.id).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));

    // Unknown IDs give NotFound.
    let bogus_run = RunId::generate();
    let bogus_call = CallId::generate();
    assert!(matches!(
        store.begin_run(&bogus_run).await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store.load_run(&bogus_run).await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .freeze_injections(&bogus_run, &Injections::default())
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store.finish_before(&bogus_run).await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .record_reply(&bogus_run, 1, &MessageId::generate(), &ChatReply::default())
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .freeze_arguments(&bogus_call, &JsonObject::new(), &JsonObject::new())
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .start_tool(
                &bogus_call,
                &QualifiedTool::parse("music.play").unwrap(),
                Replay::Unsafe
            )
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .finish_tool(
                &bogus_call,
                "music.play",
                &ToolResult::text(ToolOutcome::Ok, "ok"),
            )
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store.complete_run(&bogus_run).await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .fail_run(
                &bogus_run,
                &RunError {
                    code: FailureCode::Internal,
                    message: "x".into()
                }
            )
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store.finish_cancel(&bogus_run).await,
        Err(StoreError::NotFound)
    ));

    // Begin run: queued -> running.
    store.begin_run(&run.id).await.unwrap();
    // Calling begin_run again while running -> StaleState.
    assert!(matches!(
        store.begin_run(&run.id).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));

    // Transaction 2a: freeze_injections keeps first value if called twice.
    let inj1 = Injections {
        instructions: vec![NamedText {
            name: "soul".into(),
            text: "be brief".into(),
        }],
        background: vec![NamedText {
            name: "mem".into(),
            text: "likes jazz".into(),
        }],
    };
    let inj2 = Injections {
        instructions: vec![NamedText {
            name: "other".into(),
            text: "ignored".into(),
        }],
        background: vec![],
    };
    store.freeze_injections(&run.id, &inj1).await.unwrap();
    store.freeze_injections(&run.id, &inj2).await.unwrap();

    // Transaction 2b: finish_before.
    store.finish_before(&run.id).await.unwrap();

    let state = store.load_run(&run.id).await.unwrap();
    assert_eq!(state.injections, Some(inj1.clone()));
    assert!(state.before_done);

    // Transaction 3: record_reply with text and two tool calls.
    let msg1 = MessageId::generate();
    let reply1 = ChatReply {
        text: Some("Searching...".into()),
        reasoning: Some("need to play music".into()),
        calls: vec![
            ModelToolCall {
                id: "provider-1".into(),
                name: "music__play".into(),
                arguments: r#"{"song":"blue"}"#.into(),
            },
            ModelToolCall {
                id: "provider-2".into(),
                name: "bad__tool".into(),
                arguments: "not-json".into(),
            },
        ],
        usage: None,
    };
    let turn1 = store
        .record_reply(&run.id, 1, &msg1, &reply1)
        .await
        .unwrap();
    assert_eq!(turn1.calls.len(), 2);
    let call1 = &turn1.calls[0].id;
    let call2 = &turn1.calls[1].id;
    assert_ne!(call1, call2);

    // Cannot complete_run while calls are unfinished.
    assert!(matches!(
        store.complete_run(&run.id).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));

    // Cannot start_tool before freeze_arguments.
    let music_play = QualifiedTool::parse("music.play").unwrap();
    assert!(matches!(
        store.start_tool(call1, &music_play, Replay::Unsafe).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));

    // Transaction 4a: freeze_arguments keeps first value if called twice.
    let args1 = json_obj(json!({ "song": "blue" }));
    let args2 = json_obj(json!({ "song": "red" }));
    assert_eq!(
        store
            .freeze_arguments(call1, &args1, &JsonObject::new())
            .await
            .unwrap(),
        args1
    );
    assert_eq!(
        store
            .freeze_arguments(call1, &args2, &JsonObject::new())
            .await
            .unwrap(),
        args1
    );

    // Transaction 4b: start_tool.
    store
        .start_tool(call1, &music_play, Replay::Unsafe)
        .await
        .unwrap();
    // Second start_tool -> StaleState; freeze_arguments on Started -> StaleState.
    assert!(matches!(
        store.start_tool(call1, &music_play, Replay::Unsafe).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
    assert!(matches!(
        store.freeze_arguments(call1, &args2, &JsonObject::new()).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));

    // Transaction 5: finish_tool on Started call1 and Pending call2 (e.g. blocked/invalid).
    let res1 = ToolResult::text(ToolOutcome::Ok, "playing blue");
    store.finish_tool(call1, "music.play", &res1).await.unwrap();
    // Finishing already-done call -> StaleState.
    assert!(matches!(
        store.finish_tool(call1, "music.play", &res1).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));

    let res2 = ToolResult::text(ToolOutcome::Error, "unknown tool");
    store.finish_tool(call2, "bad__tool", &res2).await.unwrap();

    // Turn 2: final reply with text and no tool calls.
    let msg2 = MessageId::generate();
    let reply2 = ChatReply {
        text: Some("All done!".into()),
        reasoning: None,
        calls: vec![],
        usage: None,
    };
    store
        .record_reply(&run.id, 2, &msg2, &reply2)
        .await
        .unwrap();

    // Complete run.
    store.complete_run(&run.id).await.unwrap();
    // No further transitions after terminal state.
    assert!(matches!(
        store.complete_run(&run.id).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
    assert!(matches!(
        store.begin_run(&run.id).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));

    // Verify get_run for owner vs another plugin.
    let view = store.get_run("discord", &run.id).await.unwrap().unwrap();
    assert_eq!(view.status, RunStatus::Completed);
    assert_eq!(view.text.as_deref(), Some("All done!"));
    assert_eq!(view.error, None);
    assert_eq!(view.session, "discord/ch-1");
    assert_eq!(store.get_run("other", &run.id).await.unwrap(), None);

    // Verify public event payloads and metadata visibility.
    let own_events = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: vec![],
                agents: None,
                types: None,
            },
            0,
            100,
        )
        .await
        .unwrap();
    let kinds: Vec<EventType> = own_events.events.iter().map(|e| e.kind).collect();
    assert_eq!(
        kinds,
        vec![
            EventType::RunQueued,
            EventType::RunStarted,
            EventType::ModelCompleted,
            EventType::MessageCompleted,
            EventType::ToolStarted,
            EventType::ToolCompleted,
            EventType::ToolCompleted,
            EventType::ModelCompleted,
            EventType::MessageCompleted,
            EventType::RunCompleted,
        ]
    );
    for ev in &own_events.events {
        assert_eq!(ev.metadata, Some(json!({ "reply_to": "msg-99" })));
        let serialized = serde_json::to_string(&ev.data).unwrap();
        assert!(!serialized.contains("secret-user-7"));
        assert!(!serialized.contains("be brief"));
        assert!(!serialized.contains("likes jazz"));
    }
    assert_eq!(
        own_events.events[2].data,
        json!({ "message_id": msg1, "turn": 1, "usage": null })
    );
    assert_eq!(
        own_events.events[3].data,
        json!({ "message_id": msg1, "turn": 1, "text": "Searching..." })
    );
    assert_eq!(
        own_events.events[4].data,
        json!({ "call_id": call1, "turn": 1, "tool": "music.play", "arguments": { "song": "blue" } })
    );
    assert_eq!(
        own_events.events[5].data,
        json!({ "call_id": call1, "turn": 1, "tool": "music.play", "outcome": "ok", "text": "playing blue" })
    );
    assert_eq!(own_events.events[9].data, json!({ "text": "All done!" }));

    // Observer plugin sees events for observed agent, WITHOUT metadata.
    let obs_events = store
        .read_events(
            "auditor",
            &EventFilter {
                own: false,
                observe: vec!["music-bot".into()],
                agents: None,
                types: None,
            },
            0,
            100,
        )
        .await
        .unwrap();
    assert_eq!(obs_events.events.len(), own_events.events.len());
    for ev in &obs_events.events {
        assert_eq!(ev.metadata, None);
    }
}

#[tokio::test]
async fn history_and_reset_session() {
    let (_dir, store) = open_temp_store().await;
    let session = SessionKey {
        plugin: "discord".into(),
        name: "room-1".into(),
    };

    // Unknown session -> NotFound.
    assert_eq!(
        store.reset_session(&session).await.unwrap(),
        ResetSession::NotFound
    );

    // Create and finish 3 runs in room-1.
    let mut runs = Vec::new();
    for i in 1..=3 {
        let r = create_ok(
            &store,
            new_run("discord", "bot", Some("room-1"), &format!("h-{i}")),
        )
        .await;
        // Session is busy while unfinished.
        assert_eq!(
            store.reset_session(&session).await.unwrap(),
            ResetSession::Busy
        );
        store.begin_run(&r.id).await.unwrap();
        store
            .record_reply(
                &r.id,
                1,
                &MessageId::generate(),
                &ChatReply {
                    text: Some(format!("reply-{i}")),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        store.complete_run(&r.id).await.unwrap();
        runs.push(r);
    }

    // Create a 4th run and check history with limit = 2: newest 2, oldest first.
    let r4 = create_ok(&store, new_run("discord", "bot", Some("room-1"), "h-4")).await;
    let hist = store.history(&r4, 2).await.unwrap();
    assert_eq!(hist.len(), 2);
    assert_eq!(hist[0].turns[0].text.as_deref(), Some("reply-2"));
    assert_eq!(hist[1].turns[0].text.as_deref(), Some("reply-3"));
    assert!(store.history(&r4, 0).await.unwrap().is_empty());

    // Finish r4, reset session, create r5: r5 sees no earlier history.
    store.begin_run(&r4.id).await.unwrap();
    store.complete_run(&r4.id).await.unwrap();
    assert_eq!(
        store.reset_session(&session).await.unwrap(),
        ResetSession::Done
    );

    let r5 = create_ok(&store, new_run("discord", "bot", Some("room-1"), "h-5")).await;
    assert!(store.history(&r5, 10).await.unwrap().is_empty());
    store.begin_run(&r5.id).await.unwrap();
    store.complete_run(&r5.id).await.unwrap();

    let r6 = create_ok(&store, new_run("discord", "bot", Some("room-1"), "h-6")).await;
    let hist_after_reset = store.history(&r6, 10).await.unwrap();
    assert_eq!(hist_after_reset.len(), 1);
    assert_eq!(
        hist_after_reset[0].input,
        vec![InputPart::Text {
            text: "hello h-5".into()
        }]
    );
}

#[tokio::test]
async fn concurrent_create_run_watch_cursor_in_order() {
    let (_dir, store) = open_temp_store().await;
    let store = Arc::new(store);
    let total = 50usize;

    let mut rx = store.watch_cursor();
    let reader_store = Arc::clone(&store);
    let reader = tokio::spawn(async move {
        let filter = EventFilter {
            own: true,
            observe: vec![],
            agents: None,
            types: Some(vec![EventType::RunQueued]),
        };
        let mut after: Cursor = 0;
        let mut seen = Vec::with_capacity(total);

        loop {
            let batch = reader_store
                .read_events("bench", &filter, after, 7)
                .await
                .unwrap();
            for ev in batch.events {
                seen.push(ev.cursor);
            }
            after = batch.scanned_to;
            if seen.len() == total {
                break;
            }
            if *rx.borrow_and_update() <= after && rx.changed().await.is_err() {
                break;
            }
        }
        seen
    });

    let barrier = Arc::new(Barrier::new(total));
    let mut writers = Vec::with_capacity(total);
    for i in 0..total {
        let s = Arc::clone(&store);
        let b = Arc::clone(&barrier);
        writers.push(tokio::spawn(async move {
            b.wait().await;
            let req = new_run("bench", "bot", None, &format!("c-{i}"));
            match s.create_run(req, 100, &[], None).await.unwrap() {
                CreateRun::Created(_) => {}
                other => panic!("expected Created, got {other:?}"),
            }
        }));
    }

    for w in writers {
        w.await.unwrap();
    }
    let seen = reader.await.unwrap();
    assert_eq!(seen.len(), total);
    let unique: BTreeSet<Cursor> = seen.iter().copied().collect();
    assert_eq!(unique.len(), total);
    for pair in seen.windows(2) {
        assert!(
            pair[0] < pair[1],
            "cursors not strictly increasing: {seen:?}"
        );
    }
}

#[tokio::test]
async fn hook_resolve_before_suspend_and_racing_resolves() {
    let (_dir, store) = open_temp_store().await;
    let store = Arc::new(store);

    let run = create_ok(&store, new_run("discord", "bot", Some("s1"), "hk-1")).await;
    store.begin_run(&run.id).await.unwrap();

    let slot = HookSlot {
        run_id: run.id.clone(),
        call_id: None,
        turn_number: None,
        reason: None,
        plugin: "approval".into(),
        point: HookPoint::RunBefore,
        mode: HookMode::Gate,
    };

    // open_hook is idempotent.
    let rec1 = store.open_hook(&slot).await.unwrap();
    let rec2 = store.open_hook(&slot).await.unwrap();
    assert_eq!(rec1.id, rec2.id);
    assert_eq!(rec1.state, HookState::Calling);

    // Another plugin gets NotFound on resolve_hook.
    assert_eq!(
        store
            .resolve_hook(
                "intruder",
                &rec1.id,
                &HookDecision::Continue,
                None,
                Utc::now()
            )
            .await
            .unwrap(),
        ResolveHook::NotFound
    );

    // Two racing resolves while Calling: exactly one wins (Recorded), the other gets AlreadyResolved.
    let barrier = Arc::new(Barrier::new(2));
    let decision_a = HookDecision::Block {
        reason: "denied".into(),
    };
    let decision_b = HookDecision::Continue;

    let s1 = Arc::clone(&store);
    let b1 = Arc::clone(&barrier);
    let hid1 = rec1.id.clone();
    let da = decision_a.clone();
    let t1 = tokio::spawn(async move {
        b1.wait().await;
        s1.resolve_hook("approval", &hid1, &da, Some("alice"), Utc::now())
            .await
            .unwrap()
    });

    let s2 = Arc::clone(&store);
    let b2 = Arc::clone(&barrier);
    let hid2 = rec1.id.clone();
    let db = decision_b.clone();
    let t2 = tokio::spawn(async move {
        b2.wait().await;
        s2.resolve_hook("approval", &hid2, &db, Some("bob"), Utc::now())
            .await
            .unwrap()
    });

    let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
    let winner_decision = match (r1, r2) {
        (ResolveHook::Recorded, ResolveHook::AlreadyResolved) => decision_a,
        (ResolveHook::AlreadyResolved, ResolveHook::Recorded) => decision_b,
        other => panic!("expected exactly one Recorded and one AlreadyResolved, got {other:?}"),
    };

    // suspend_hook after resolve returns AlreadyResolved with the winning decision.
    assert_eq!(
        store
            .suspend_hook(&rec1.id, Utc::now() + Duration::minutes(5))
            .await
            .unwrap(),
        SuspendHook::AlreadyResolved(winner_decision.clone())
    );

    // settle_hook returns the earlier decision (does not overwrite it).
    let fallback = HookDecision::Block {
        reason: "fallback".into(),
    };
    assert_eq!(
        store.settle_hook(&rec1.id, &fallback).await.unwrap(),
        winner_decision
    );
}

#[tokio::test]
async fn hook_expiry_and_resolve_at_or_after_expiry() {
    let (_dir, store) = open_temp_store().await;
    let run = create_ok(&store, new_run("discord", "bot", Some("s-exp"), "exp-1")).await;
    store.begin_run(&run.id).await.unwrap();

    let slot = HookSlot {
        run_id: run.id.clone(),
        call_id: None,
        turn_number: None,
        reason: None,
        plugin: "approval".into(),
        point: HookPoint::RunBefore,
        mode: HookMode::Gate,
    };
    let rec = store.open_hook(&slot).await.unwrap();

    let expires_at = Utc::now() + Duration::seconds(60);
    assert_eq!(store.next_expiry().await.unwrap(), None);
    assert_eq!(
        store.suspend_hook(&rec.id, expires_at).await.unwrap(),
        SuspendHook::Suspended
    );
    assert_eq!(store.next_expiry().await.unwrap(), Some(expires_at));

    // Resolve AT expiry: returns AlreadyResolved and changes nothing.
    assert_eq!(
        store
            .resolve_hook(
                "approval",
                &rec.id,
                &HookDecision::Continue,
                None,
                expires_at
            )
            .await
            .unwrap(),
        ResolveHook::AlreadyResolved
    );
    // Resolve AFTER expiry: returns AlreadyResolved and changes nothing.
    assert_eq!(
        store
            .resolve_hook(
                "approval",
                &rec.id,
                &HookDecision::Continue,
                None,
                expires_at + Duration::seconds(1)
            )
            .await
            .unwrap(),
        ResolveHook::AlreadyResolved
    );

    // Run is still suspended and next_expiry still set.
    assert_eq!(
        store.load_run(&run.id).await.unwrap().run.status,
        RunStatus::Suspended
    );
    assert_eq!(store.next_expiry().await.unwrap(), Some(expires_at));

    // expire_hooks before expiry does nothing.
    assert!(
        store
            .expire_hooks(expires_at - Duration::nanoseconds(1))
            .await
            .unwrap()
            .is_empty()
    );

    // expire_hooks at expiry blocks it once and moves run to resuming.
    assert_eq!(
        store.expire_hooks(expires_at).await.unwrap(),
        vec![run.id.clone()]
    );
    assert_eq!(store.next_expiry().await.unwrap(), None);
    assert_eq!(
        store.load_run(&run.id).await.unwrap().run.status,
        RunStatus::Resuming
    );

    // Second expire_hooks is a no-op.
    assert!(
        store
            .expire_hooks(expires_at + Duration::seconds(5))
            .await
            .unwrap()
            .is_empty()
    );

    // Begin resumed run -> emits run.resumed, and open_hook returns Resolved(Block).
    store.begin_run(&run.id).await.unwrap();
    let after = store.open_hook(&slot).await.unwrap();
    assert!(matches!(
        after.state,
        HookState::Resolved(HookDecision::Block { .. })
    ));
}

#[tokio::test]
async fn cancel_in_every_state_and_every_tool_call_has_result() {
    let (_dir, store) = open_temp_store().await;

    // 1. Cancel in `queued`.
    let r_queued = create_ok(&store, new_run("discord", "bot", None, "c-queued")).await;
    // Another plugin gets NotFound.
    assert_eq!(
        store.request_cancel("other", &r_queued.id).await.unwrap(),
        CancelRun::NotFound
    );
    assert_eq!(
        store.request_cancel("discord", &r_queued.id).await.unwrap(),
        CancelRun::Cancelled
    );
    // Cancel again on terminal Cancelled -> AlreadyFinished(Cancelled).
    assert_eq!(
        store.request_cancel("discord", &r_queued.id).await.unwrap(),
        CancelRun::AlreadyFinished(RunStatus::Cancelled)
    );

    // 2. Cancel in `running` with one Started call and one Pending call.
    let r_running = create_ok(&store, new_run("discord", "bot", None, "c-running")).await;
    store.begin_run(&r_running.id).await.unwrap();
    let turn = store
        .record_reply(
            &r_running.id,
            1,
            &MessageId::generate(),
            &ChatReply {
                text: None,
                reasoning: None,
                calls: vec![
                    ModelToolCall {
                        id: "p1".into(),
                        name: "a__one".into(),
                        arguments: "{}".into(),
                    },
                    ModelToolCall {
                        id: "p2".into(),
                        name: "a__two".into(),
                        arguments: "{}".into(),
                    },
                ],
                usage: None,
            },
        )
        .await
        .unwrap();
    store
        .freeze_arguments(&turn.calls[0].id, &JsonObject::new(), &JsonObject::new())
        .await
        .unwrap();
    store
        .start_tool(
            &turn.calls[0].id,
            &QualifiedTool::parse("a.one").unwrap(),
            Replay::Unsafe,
        )
        .await
        .unwrap();

    assert_eq!(
        store
            .request_cancel("discord", &r_running.id)
            .await
            .unwrap(),
        CancelRun::Cancelling
    );
    // Calling request_cancel again while Cancelling stays Cancelling.
    assert_eq!(
        store
            .request_cancel("discord", &r_running.id)
            .await
            .unwrap(),
        CancelRun::Cancelling
    );
    store.finish_cancel(&r_running.id).await.unwrap();

    let state = store.load_run(&r_running.id).await.unwrap();
    assert_eq!(state.run.status, RunStatus::Cancelled);
    assert_eq!(state.turns[0].calls[0].status, ToolCallStatus::Done);
    assert_eq!(
        state.turns[0].calls[0].result.as_ref().unwrap().outcome,
        ToolOutcome::Unknown
    );
    assert_eq!(state.turns[0].calls[1].status, ToolCallStatus::Done);
    assert_eq!(
        state.turns[0].calls[1].result.as_ref().unwrap().outcome,
        ToolOutcome::Cancelled
    );

    // 3. Cancel in `suspended` with a Pending tool call and open hook.
    let r_susp = create_ok(&store, new_run("discord", "bot", None, "c-susp")).await;
    store.begin_run(&r_susp.id).await.unwrap();
    let t_susp = store
        .record_reply(
            &r_susp.id,
            1,
            &MessageId::generate(),
            &ChatReply {
                calls: vec![ModelToolCall {
                    id: "p1".into(),
                    name: "k8s__restart".into(),
                    arguments: "{}".into(),
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let hook = store
        .open_hook(&HookSlot {
            run_id: r_susp.id.clone(),
            call_id: Some(t_susp.calls[0].id.clone()),
            turn_number: None,
            reason: None,
            plugin: "approval".into(),
            point: HookPoint::ToolBefore,
            mode: HookMode::Gate,
        })
        .await
        .unwrap();
    store
        .suspend_hook(&hook.id, Utc::now() + Duration::minutes(10))
        .await
        .unwrap();

    assert_eq!(
        store.request_cancel("discord", &r_susp.id).await.unwrap(),
        CancelRun::Cancelled
    );
    // Open hook was closed -> resolve_hook returns AlreadyResolved.
    assert_eq!(
        store
            .resolve_hook(
                "approval",
                &hook.id,
                &HookDecision::Continue,
                None,
                Utc::now()
            )
            .await
            .unwrap(),
        ResolveHook::AlreadyResolved
    );
    let susp_state = store.load_run(&r_susp.id).await.unwrap();
    assert_eq!(susp_state.turns[0].calls[0].status, ToolCallStatus::Done);
    assert_eq!(
        susp_state.turns[0].calls[0]
            .result
            .as_ref()
            .unwrap()
            .outcome,
        ToolOutcome::Cancelled
    );

    // 4. Cancel in `resuming` with a Pending tool call.
    let r_res = create_ok(&store, new_run("discord", "bot", None, "c-res")).await;
    store.begin_run(&r_res.id).await.unwrap();
    let t_res = store
        .record_reply(
            &r_res.id,
            1,
            &MessageId::generate(),
            &ChatReply {
                calls: vec![ModelToolCall {
                    id: "p1".into(),
                    name: "k8s__restart".into(),
                    arguments: "{}".into(),
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let hook_res = store
        .open_hook(&HookSlot {
            run_id: r_res.id.clone(),
            call_id: Some(t_res.calls[0].id.clone()),
            turn_number: None,
            reason: None,
            plugin: "approval".into(),
            point: HookPoint::ToolBefore,
            mode: HookMode::Gate,
        })
        .await
        .unwrap();
    store
        .suspend_hook(&hook_res.id, Utc::now() + Duration::minutes(10))
        .await
        .unwrap();
    assert_eq!(
        store
            .resolve_hook(
                "approval",
                &hook_res.id,
                &HookDecision::Continue,
                None,
                Utc::now()
            )
            .await
            .unwrap(),
        ResolveHook::Resuming(r_res.id.clone())
    );
    assert_eq!(
        store.request_cancel("discord", &r_res.id).await.unwrap(),
        CancelRun::Cancelled
    );
    let res_state = store.load_run(&r_res.id).await.unwrap();
    assert_eq!(res_state.turns[0].calls[0].status, ToolCallStatus::Done);
    assert_eq!(
        res_state.turns[0].calls[0].result.as_ref().unwrap().outcome,
        ToolOutcome::Cancelled
    );

    // 5. Cancel in terminal `completed` and `failed`.
    let r_done = create_ok(&store, new_run("discord", "bot", None, "c-done")).await;
    store.begin_run(&r_done.id).await.unwrap();
    store.complete_run(&r_done.id).await.unwrap();
    assert_eq!(
        store.request_cancel("discord", &r_done.id).await.unwrap(),
        CancelRun::AlreadyFinished(RunStatus::Completed)
    );

    let r_fail = create_ok(&store, new_run("discord", "bot", None, "c-fail")).await;
    store.begin_run(&r_fail.id).await.unwrap();
    store
        .fail_run(
            &r_fail.id,
            &RunError {
                code: FailureCode::MaxTurns,
                message: "too many turns".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store.request_cancel("discord", &r_fail.id).await.unwrap(),
        CancelRun::AlreadyFinished(RunStatus::Failed)
    );
}

#[tokio::test]
async fn read_events_scanned_to_and_subscriptions() {
    let (_dir, store) = open_temp_store().await;

    // Create 5 runs from plugin A and 1 from plugin B.
    for i in 1..=5 {
        create_ok(
            &store,
            new_run("plugin-a", "agent-a", None, &format!("a-{i}")),
        )
        .await;
    }
    let rb = create_ok(&store, new_run("plugin-b", "agent-b", None, "b-1")).await;
    store.begin_run(&rb.id).await.unwrap();
    store.complete_run(&rb.id).await.unwrap();

    // Narrow filter for plugin-b with limit 1:
    // Matching cursors are 6 (run.queued), 7 (run.started), 8 (run.completed).
    let filter_b = EventFilter {
        own: true,
        observe: vec![],
        agents: None,
        types: None,
    };
    let b1 = store
        .read_events("plugin-b", &filter_b, 0, 1)
        .await
        .unwrap();
    assert_eq!(b1.events.len(), 1);
    assert_eq!(b1.events[0].kind, EventType::RunQueued);
    assert_eq!(b1.scanned_to, b1.events[0].cursor); // Did NOT skip cursor 7!

    let b2 = store
        .read_events("plugin-b", &filter_b, b1.scanned_to, 10)
        .await
        .unwrap();
    assert_eq!(b2.events.len(), 2);
    assert_eq!(b2.events[0].kind, EventType::RunStarted);
    assert_eq!(b2.events[1].kind, EventType::RunCompleted);
    assert_eq!(b2.scanned_to, b2.events[1].cursor);

    // Non-matching filter moves scanned_to all the way to the log's end.
    let non_matching = store
        .read_events(
            "plugin-c",
            &EventFilter {
                own: true,
                observe: vec![],
                agents: None,
                types: None,
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert!(non_matching.events.is_empty());
    assert_eq!(non_matching.scanned_to, b2.scanned_to);

    // Subscriptions: Earliest vs Now, Conflict, Ack monotonic, Delete.
    assert_eq!(
        store
            .open_subscription("plugin-b", "sub1", "filter-v1", SubscribeFrom::Earliest)
            .await
            .unwrap(),
        OpenSubscription::Open { acked: 0 }
    );
    assert_eq!(
        store
            .open_subscription("plugin-b", "sub2", "filter-v1", SubscribeFrom::Now)
            .await
            .unwrap(),
        OpenSubscription::Open {
            acked: b2.scanned_to
        }
    );
    assert_eq!(
        store
            .open_subscription("plugin-b", "sub1", "filter-v2", SubscribeFrom::Earliest)
            .await
            .unwrap(),
        OpenSubscription::Conflict
    );

    store.ack("plugin-b", "sub1", 5).await.unwrap();
    // Older cursor is ignored.
    store.ack("plugin-b", "sub1", 2).await.unwrap();
    assert_eq!(
        store
            .open_subscription("plugin-b", "sub1", "filter-v1", SubscribeFrom::Now)
            .await
            .unwrap(),
        OpenSubscription::Open { acked: 5 }
    );

    // Other plugin gets NotFound on ack and delete.
    assert!(matches!(
        store.ack("plugin-a", "sub1", 6).await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store.delete_subscription("plugin-a", "sub1").await,
        Err(StoreError::NotFound)
    ));

    // Delete allows reopening with a different filter.
    store.delete_subscription("plugin-b", "sub1").await.unwrap();
    assert_eq!(
        store
            .open_subscription("plugin-b", "sub1", "filter-v2", SubscribeFrom::Earliest)
            .await
            .unwrap(),
        OpenSubscription::Open { acked: 0 }
    );
}

#[tokio::test]
async fn reopen_after_drop_without_closing_preserves_everything() {
    let dir = TempDir::new().expect("temp dir");
    let path = dir.path().join("persist.db");

    let (run1_id, run2_id, call_id, hook_id, expires_at, last_cursor) = {
        let store = SqliteStore::open(&path).await.unwrap();

        let mut req1 = new_run("discord", "bot", Some("s1"), "p-1");
        req1.metadata = Some(json!({ "k": "v" }));
        let r1 = create_ok(&store, req1).await;
        store.begin_run(&r1.id).await.unwrap();
        let t1 = store
            .record_reply(
                &r1.id,
                1,
                &MessageId::generate(),
                &ChatReply {
                    text: Some("hi".into()),
                    reasoning: Some("thought".into()),
                    calls: vec![ModelToolCall {
                        id: "c".into(),
                        name: "m__p".into(),
                        arguments: "{}".into(),
                    }],
                    usage: None,
                },
            )
            .await
            .unwrap();
        let cid = t1.calls[0].id.clone();
        store
            .freeze_arguments(&cid, &json_obj(json!({ "x": 1 })), &JsonObject::new())
            .await
            .unwrap();
        let hk = store
            .open_hook(&HookSlot {
                run_id: r1.id.clone(),
                call_id: Some(cid.clone()),
                turn_number: None,
                reason: None,
                plugin: "approval".into(),
                point: HookPoint::ToolBefore,
                mode: HookMode::Gate,
            })
            .await
            .unwrap();
        let exp = Utc::now() + Duration::minutes(30);
        store.suspend_hook(&hk.id, exp).await.unwrap();

        let r2 = create_ok(&store, new_run("discord", "bot", Some("s2"), "p-2")).await;
        store
            .open_subscription("discord", "main", "f", SubscribeFrom::Earliest)
            .await
            .unwrap();
        let cur = *store.watch_cursor().borrow();
        store.ack("discord", "main", cur).await.unwrap();

        // Drop `store` directly without closing pools!
        (r1.id, r2.id, cid, hk.id, exp, cur)
    };

    let reopened = SqliteStore::open(&path).await.unwrap();
    assert_eq!(*reopened.watch_cursor().borrow(), last_cursor);

    let unfinished = reopened.unfinished_runs().await.unwrap();
    assert_eq!(unfinished.len(), 2);
    assert_eq!(unfinished[0].id, run1_id);
    assert_eq!(unfinished[0].status, RunStatus::Suspended);
    assert_eq!(unfinished[1].id, run2_id);
    assert_eq!(unfinished[1].status, RunStatus::Queued);

    let st = reopened.load_run(&run1_id).await.unwrap();
    assert_eq!(st.turns.len(), 1);
    assert_eq!(st.turns[0].calls[0].id, call_id);
    assert_eq!(
        st.turns[0].calls[0].frozen_arguments,
        Some(json_obj(json!({ "x": 1 })))
    );
    assert_eq!(reopened.next_expiry().await.unwrap(), Some(expires_at));
    assert_eq!(
        reopened
            .resolve_hook(
                "approval",
                &hook_id,
                &HookDecision::Continue,
                None,
                Utc::now()
            )
            .await
            .unwrap(),
        ResolveHook::Resuming(run1_id.clone())
    );
    assert_eq!(
        reopened
            .open_subscription("discord", "main", "f", SubscribeFrom::Earliest)
            .await
            .unwrap(),
        OpenSubscription::Open { acked: last_cursor }
    );

    // Ensure duplicate request_id still recognized after reopen.
    let dup = reopened
        .create_run(new_run("discord", "bot", Some("s1"), "p-1"), 100, &[], None)
        .await
        .unwrap();
    assert_eq!(
        dup,
        CreateRun::Duplicate {
            run_id: run1_id,
            status: RunStatus::Resuming,
            steered: None,
        }
    );
}

#[tokio::test]
async fn hook_not_found_and_stale_state_cases() {
    let (_dir, store) = open_temp_store().await;

    let bogus_run = RunId::generate();
    let bogus_hook = HookId::generate();

    // open_hook on unknown run -> NotFound.
    assert!(matches!(
        store
            .open_hook(&HookSlot {
                run_id: bogus_run,
                call_id: None,
                turn_number: None,
                reason: None,
                plugin: "approval".into(),
                point: HookPoint::RunBefore,
                mode: HookMode::Gate,
            })
            .await,
        Err(StoreError::NotFound)
    ));

    // suspend_hook / settle_hook on unknown hook -> NotFound.
    assert!(matches!(
        store
            .suspend_hook(&bogus_hook, Utc::now() + Duration::seconds(30))
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .settle_hook(&bogus_hook, &HookDecision::Continue)
            .await,
        Err(StoreError::NotFound)
    ));
    assert_eq!(
        store
            .resolve_hook(
                "approval",
                &bogus_hook,
                &HookDecision::Continue,
                None,
                Utc::now()
            )
            .await
            .unwrap(),
        ResolveHook::NotFound
    );

    // open_hook on queued run -> StaleState.
    let run = create_ok(&store, new_run("discord", "bot", None, "hk-err")).await;
    let slot = HookSlot {
        run_id: run.id.clone(),
        call_id: None,
        turn_number: None,
        reason: None,
        plugin: "approval".into(),
        point: HookPoint::RunBefore,
        mode: HookMode::Gate,
    };
    assert!(matches!(
        store.open_hook(&slot).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));

    store.begin_run(&run.id).await.unwrap();

    // open_hook with bogus call_id -> NotFound.
    assert!(matches!(
        store
            .open_hook(&HookSlot {
                run_id: run.id.clone(),
                call_id: Some(CallId::generate()),
                turn_number: None,
                reason: None,
                plugin: "approval".into(),
                point: HookPoint::ToolBefore,
                mode: HookMode::Gate,
            })
            .await,
        Err(StoreError::NotFound)
    ));

    let rec = store.open_hook(&slot).await.unwrap();
    store
        .suspend_hook(&rec.id, Utc::now() + Duration::seconds(60))
        .await
        .unwrap();

    // suspend_hook / settle_hook on already suspended run/hook -> StaleState.
    assert!(matches!(
        store
            .suspend_hook(&rec.id, Utc::now() + Duration::seconds(120))
            .await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
    assert!(matches!(
        store.settle_hook(&rec.id, &HookDecision::Continue).await,
        Err(StoreError::StaleState(id)) if id == run.id
    ));
}

#[tokio::test]
async fn fail_run_and_finish_tool_while_cancelling_and_null_final_text() {
    let (_dir, store) = open_temp_store().await;

    // 1. fail_run finalizes Pending -> Cancelled, Started -> Unknown, and emits run.failed.
    let r_fail = create_ok(&store, new_run("discord", "bot", None, "f-1")).await;
    store.begin_run(&r_fail.id).await.unwrap();
    let turn = store
        .record_reply(
            &r_fail.id,
            1,
            &MessageId::generate(),
            &ChatReply {
                text: None,
                reasoning: None,
                calls: vec![
                    ModelToolCall {
                        id: "1".into(),
                        name: "svc__a".into(),
                        arguments: "{}".into(),
                    },
                    ModelToolCall {
                        id: "2".into(),
                        name: "svc__b".into(),
                        arguments: "{}".into(),
                    },
                ],
                usage: None,
            },
        )
        .await
        .unwrap();
    store
        .freeze_arguments(&turn.calls[0].id, &JsonObject::new(), &JsonObject::new())
        .await
        .unwrap();
    store
        .start_tool(
            &turn.calls[0].id,
            &QualifiedTool::parse("svc.a").unwrap(),
            Replay::Unsafe,
        )
        .await
        .unwrap();

    let err = RunError {
        code: FailureCode::LlmError,
        message: "upstream 500".into(),
    };
    store.fail_run(&r_fail.id, &err).await.unwrap();

    let view = store.get_run("discord", &r_fail.id).await.unwrap().unwrap();
    assert_eq!(view.status, RunStatus::Failed);
    assert_eq!(view.text, None);
    assert_eq!(view.error, Some(err));

    let st = store.load_run(&r_fail.id).await.unwrap();
    assert_eq!(
        st.turns[0].calls[0].result.as_ref().unwrap().outcome,
        ToolOutcome::Unknown
    );
    assert_eq!(
        st.turns[0].calls[1].result.as_ref().unwrap().outcome,
        ToolOutcome::Cancelled
    );

    let evs = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: vec![],
                agents: None,
                types: None,
            },
            0,
            100,
        )
        .await
        .unwrap();
    // record_reply had text: None so no message.completed was emitted, only model.completed.
    let kinds: Vec<EventType> = evs.events.iter().map(|e| e.kind).collect();
    assert_eq!(
        kinds,
        vec![
            EventType::RunQueued,
            EventType::RunStarted,
            EventType::ModelCompleted,
            EventType::ToolStarted,
            EventType::ToolCompleted,
            EventType::RunFailed,
        ]
    );
    let completed = &evs.events[4].data;
    assert_eq!(completed["call_id"], evs.events[3].data["call_id"]);
    assert_eq!(completed["turn"], json!(1));
    assert_eq!(completed["tool"], json!("svc.a"));
    assert_eq!(completed["outcome"], json!("unknown"));
    assert_eq!(
        evs.events[5].data,
        json!({ "code": "llm_error", "message": "upstream 500" })
    );

    // 2. finish_tool succeeds while Cancelling.
    let r_canc = create_ok(&store, new_run("discord", "bot", None, "f-2")).await;
    store.begin_run(&r_canc.id).await.unwrap();
    let t_canc = store
        .record_reply(
            &r_canc.id,
            1,
            &MessageId::generate(),
            &ChatReply {
                calls: vec![ModelToolCall {
                    id: "1".into(),
                    name: "svc__a".into(),
                    arguments: "{}".into(),
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    store
        .freeze_arguments(&t_canc.calls[0].id, &JsonObject::new(), &JsonObject::new())
        .await
        .unwrap();
    store
        .start_tool(
            &t_canc.calls[0].id,
            &QualifiedTool::parse("svc.a").unwrap(),
            Replay::Unsafe,
        )
        .await
        .unwrap();
    assert_eq!(
        store.request_cancel("discord", &r_canc.id).await.unwrap(),
        CancelRun::Cancelling
    );
    store
        .finish_tool(
            &t_canc.calls[0].id,
            "svc.a",
            &ToolResult::text(ToolOutcome::Ok, "finished in grace"),
        )
        .await
        .unwrap();
    store.finish_cancel(&r_canc.id).await.unwrap();
    let canc_st = store.load_run(&r_canc.id).await.unwrap();
    assert_eq!(
        canc_st.turns[0].calls[0].result.as_ref().unwrap().outcome,
        ToolOutcome::Ok
    );

    // 3. complete_run with no text emits {"text": null}.
    let r_empty = create_ok(&store, new_run("discord", "bot", None, "f-3")).await;
    store.begin_run(&r_empty.id).await.unwrap();
    store.complete_run(&r_empty.id).await.unwrap();
    let done_evs = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: vec![],
                agents: None,
                types: Some(vec![EventType::RunCompleted]),
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(done_evs.events.len(), 1);
    assert_eq!(done_evs.events[0].data, json!({ "text": null }));
}

#[tokio::test]
async fn tool_result_images_persist_enforce_limits_and_stay_out_of_load_run_and_events() {
    use weftline::types::ToolImage;

    let (_dir, store) = open_temp_store().await;
    let run = create_ok(&store, new_run("discord", "bot", Some("s-img"), "img-1")).await;
    store.begin_run(&run.id).await.unwrap();
    store.finish_before(&run.id).await.unwrap();

    // Turn 1: two calls, 2 images + 1 image.
    let t1 = store
        .record_reply(
            &run.id,
            1,
            &MessageId::generate(),
            &ChatReply {
                text: None,
                reasoning: None,
                calls: vec![
                    ModelToolCall {
                        id: "p1".into(),
                        name: "svc__a".into(),
                        arguments: "{}".into(),
                    },
                    ModelToolCall {
                        id: "p2".into(),
                        name: "svc__b".into(),
                        arguments: "{}".into(),
                    },
                ],
                usage: None,
            },
        )
        .await
        .unwrap();

    let img_a1 = ToolImage {
        mime_type: "image/png".into(),
        data: vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 1, 1],
    };
    let img_a2 = ToolImage {
        mime_type: "image/jpeg".into(),
        data: vec![0xFF, 0xD8, 0xFF, 2, 2, 2],
    };
    let img_b1 = ToolImage {
        mime_type: "image/webp".into(),
        data: b"RIFFxxxxWEBP3333".to_vec(),
    };

    store
        .finish_tool(
            &t1.calls[0].id,
            "svc.a",
            &ToolResult {
                outcome: ToolOutcome::Ok,
                text: "[image image/png]\n[image image/jpeg]".into(),
                images: vec![img_a1.clone(), img_a2.clone()],
            },
        )
        .await
        .unwrap();
    store
        .finish_tool(
            &t1.calls[1].id,
            "svc.b",
            &ToolResult {
                outcome: ToolOutcome::Ok,
                text: "[image image/webp]".into(),
                images: vec![img_b1.clone()],
            },
        )
        .await
        .unwrap();

    // `load_run` never reads image bytes into memory.
    let loaded = store.load_run(&run.id).await.unwrap();
    assert!(
        loaded.turns[0].calls[0]
            .result
            .as_ref()
            .unwrap()
            .images
            .is_empty()
    );
    assert!(
        loaded.turns[0].calls[1]
            .result
            .as_ref()
            .unwrap()
            .images
            .is_empty()
    );

    // `tool.completed` events never contain image bytes.
    let evs = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: vec![],
                agents: None,
                types: Some(vec![EventType::ToolCompleted]),
            },
            0,
            10,
        )
        .await
        .unwrap();
    assert_eq!(evs.events.len(), 2);
    for ev in &evs.events {
        let obj = ev.data.as_object().unwrap();
        assert!(!obj.contains_key("images"));
        assert!(!obj.contains_key("data"));
    }

    // Sizes come first, in conversation order, so the engine can choose what to load.
    let meta = store.tool_image_metadata(&run.id, 1).await.unwrap();
    let a = &t1.calls[0].id;
    let b = &t1.calls[1].id;
    assert_eq!(
        meta.iter()
            .map(|m| (&m.call_id, m.position, m.size))
            .collect::<Vec<_>>(),
        vec![
            (a, 0, img_a1.data.len()),
            (a, 1, img_a2.data.len()),
            (b, 0, img_b1.data.len()),
        ]
    );
    assert!(
        store
            .tool_image_metadata(&run.id, 2)
            .await
            .unwrap()
            .is_empty()
    );

    // Only the images asked for are loaded.
    let some = store
        .load_selected_tool_images(&[(a.clone(), 1), (b.clone(), 0)])
        .await
        .unwrap();
    assert_eq!(some[a], vec![img_a2]);
    assert_eq!(some[b], vec![img_b1]);
}

#[tokio::test]
async fn old_database_with_0001_and_0002_upgrades_to_0003() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use weftline::types::ToolImage;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy.sqlite");
    let old_migrations_dir = dir.path().join("old_migrations");
    std::fs::create_dir_all(&old_migrations_dir).unwrap();

    // Copy ONLY 0001 and 0002 into a temporary migrations folder to simulate an old version.
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for file in ["0001_init.sql", "0002_frozen_call_settings.sql"] {
        std::fs::copy(
            manifest_dir.join("migrations").join(file),
            old_migrations_dir.join(file),
        )
        .unwrap();
    }

    let opts = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();

    let migrator = sqlx::migrate::Migrator::new(old_migrations_dir)
        .await
        .unwrap();
    migrator.run(&pool).await.unwrap();

    // Seed data written by the old version (a completed run with a done tool call).
    sqlx::query(
        "INSERT INTO sessions (plugin, name, reset_after_seq) VALUES ('discord', 'old-s', 0)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO runs (id, plugin, agent, session_name, request_id, fingerprint, \
                           input_json, context_json, status, before_done, final_text) \
         VALUES ('run_old', 'discord', 'bot', 'old-s', 'req_old', 'fp_old', \
                 '[{\"type\":\"text\",\"text\":\"hi\"}]', '{}', 'completed', 1, 'hello')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO turns (run_id, turn_number, message_id, text) \
         VALUES ('run_old', 1, 'msg_old', 'hello')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO tool_calls (id, run_id, turn_number, position, wire_name, raw_arguments, \
                                 status, result_outcome, result_text) \
         VALUES ('call_old', 'run_old', 1, 0, 'svc__op', '{}', 'done', 'ok', '[image image/png omitted]')",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    // Opening with the new SqliteStore must apply 0003 cleanly and preserve existing data.
    let store = SqliteStore::open(&db_path).await.unwrap();
    let old_state = store.load_run(&RunId("run_old".into())).await.unwrap();
    assert_eq!(old_state.turns.len(), 1);
    assert_eq!(
        old_state.turns[0].calls[0].result.as_ref().unwrap().text,
        "[image image/png omitted]"
    );
    let old_images = store
        .tool_image_metadata(&RunId("run_old".into()), 1)
        .await
        .unwrap();
    assert!(old_images.is_empty());

    // New runs on the upgraded database can store and load images.
    let new = create_ok(&store, new_run("discord", "bot", Some("old-s"), "req_new")).await;
    store.begin_run(&new.id).await.unwrap();
    store.finish_before(&new.id).await.unwrap();
    let t = store
        .record_reply(
            &new.id,
            1,
            &MessageId::generate(),
            &ChatReply {
                text: None,
                reasoning: None,
                calls: vec![ModelToolCall {
                    id: "p1".into(),
                    name: "svc__op".into(),
                    arguments: "{}".into(),
                }],
                usage: None,
            },
        )
        .await
        .unwrap();
    let png = ToolImage {
        mime_type: "image/png".into(),
        data: vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 42],
    };
    store
        .finish_tool(
            &t.calls[0].id,
            "svc.op",
            &ToolResult {
                outcome: ToolOutcome::Ok,
                text: "[image image/png]".into(),
                images: vec![png.clone()],
            },
        )
        .await
        .unwrap();

    let loaded_images = store
        .load_selected_tool_images(&[(t.calls[0].id.clone(), 0)])
        .await
        .unwrap();
    assert_eq!(loaded_images[&t.calls[0].id], vec![png]);

    // History still includes the old run cleanly.
    let history = store.history(&new, 10).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].turns[0].calls[0].id.as_str(), "call_old");
}

#[tokio::test]
async fn old_database_with_0001_to_0003_upgrades_to_0004() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use weftline::types::Usage;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy_0003.sqlite");
    let old_migrations_dir = dir.path().join("old_migrations");
    std::fs::create_dir_all(&old_migrations_dir).unwrap();

    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for file in [
        "0001_init.sql",
        "0002_frozen_call_settings.sql",
        "0003_tool_result_images.sql",
    ] {
        std::fs::copy(
            manifest_dir.join("migrations").join(file),
            old_migrations_dir.join(file),
        )
        .unwrap();
    }

    let opts = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();

    let migrator = sqlx::migrate::Migrator::new(old_migrations_dir)
        .await
        .unwrap();
    migrator.run(&pool).await.unwrap();

    // Seed two runs (one completed with terminal event, one failed with terminal event),
    // real events, and a subscription acked mid-log.
    sqlx::query(
        "INSERT INTO sessions (plugin, name, reset_after_seq) VALUES ('discord', 's-up', 0)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO runs (id, plugin, agent, session_name, request_id, fingerprint, \
                           input_json, context_json, metadata_json, status, before_done, final_text) \
         VALUES ('run_1', 'discord', 'bot', 's-up', 'req_1', 'fp_1', \
                 '[{\"type\":\"text\",\"text\":\"first\"}]', '{}', '{\"k\":1}', 'completed', 1, 'done 1'), \
                ('run_2', 'discord', 'bot', 's-up', 'req_2', 'fp_2', \
                 '[{\"type\":\"text\",\"text\":\"second\"}]', '{}', NULL, 'failed', 1, NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO turns (run_id, turn_number, message_id, text) \
         VALUES ('run_1', 1, 'msg_1', 'done 1')",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (kind, run_id, data) in [
        ("run.queued", "run_1", "{}"),
        ("run.started", "run_1", "{}"),
        (
            "message.completed",
            "run_1",
            r#"{"message_id":"msg_1","turn":1,"text":"done 1"}"#,
        ),
        ("run.completed", "run_1", r#"{"text":"done 1"}"#),
        ("run.queued", "run_2", "{}"),
        ("run.started", "run_2", "{}"),
        (
            "run.failed",
            "run_2",
            r#"{"code":"llm_error","message":"boom"}"#,
        ),
    ] {
        sqlx::query(
            "INSERT INTO events (kind, time, agent, session, run_id, origin_plugin, data_json) \
             VALUES (?1, '2026-12-12T00:00:00.000000000Z', 'bot', 'discord/s-up', ?2, 'discord', ?3)",
        )
        .bind(kind)
        .bind(run_id)
        .bind(data)
        .execute(&pool)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO subscriptions (plugin, name, filter, acked_cursor) \
         VALUES ('discord', 'sub-1', '{\"origin\":\"self\"}', 3)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    // Open with new code -> applies 0004.
    let store = SqliteStore::open(&db_path).await.unwrap();

    // 1. Same events and cursors preserved.
    let all = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: Vec::new(),
                agents: None,
                types: None,
            },
            0,
            100,
        )
        .await
        .unwrap();
    let cursors: Vec<Cursor> = all.events.iter().map(|e| e.cursor).collect();
    assert_eq!(cursors, vec![1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(all.events[0].run_id, Some(RunId("run_1".into())));
    assert_eq!(all.events[0].metadata, Some(json!({ "k": 1 })));
    assert_eq!(all.events[6].kind, EventType::RunFailed);

    // 2. Old turn loads with usage == None.
    let run1 = store.load_run(&RunId("run_1".into())).await.unwrap();
    assert_eq!(run1.turns.len(), 1);
    assert_eq!(run1.turns[0].usage, None);

    // 3. Subscription continues from its acked cursor.
    let sub = store
        .open_subscription(
            "discord",
            "sub-1",
            "{\"origin\":\"self\"}",
            SubscribeFrom::Now,
        )
        .await
        .unwrap();
    assert_eq!(sub, OpenSubscription::Open { acked: 3 });
    let after_ack = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: Vec::new(),
                agents: None,
                types: None,
            },
            3,
            100,
        )
        .await
        .unwrap();
    let after_cursors: Vec<Cursor> = after_ack.events.iter().map(|e| e.cursor).collect();
    assert_eq!(after_cursors, vec![4, 5, 6, 7]);

    // 4. Trigger and indexes still exist and enforce no-event-after-terminal.
    let verify_pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&db_path)
                .foreign_keys(true),
        )
        .await
        .unwrap();
    let idx_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master \
         WHERE type = 'index' AND name IN ('idx_events_run_id', 'idx_events_terminal')",
    )
    .fetch_one(&verify_pool)
    .await
    .unwrap();
    assert_eq!(idx_count, 2);
    let trigger_err = sqlx::query(
        "INSERT INTO events (kind, time, agent, session, run_id, origin_plugin, data_json) \
         VALUES ('model.completed', '2026-12-12T00:00:01.000000000Z', 'bot', 'discord/s-up', 'run_1', 'discord', '{}')",
    )
    .execute(&verify_pool)
    .await
    .expect_err("trigger must forbid events after terminal event");
    assert!(
        trigger_err
            .to_string()
            .contains("cannot append event after terminal event for run"),
        "unexpected error: {trigger_err}"
    );
    verify_pool.close().await;

    // 5. New events (session.reset with NULL run_id + new run) get strictly increasing cursors > 7.
    let session = SessionKey {
        plugin: "discord".into(),
        name: "s-up".into(),
    };
    assert_eq!(
        store.reset_session(&session).await.unwrap(),
        ResetSession::Done
    );
    let r3 = create_ok(&store, new_run("discord", "bot", Some("s-up"), "req_3")).await;
    store.begin_run(&r3.id).await.unwrap();
    store.finish_before(&r3.id).await.unwrap();
    let u = Usage {
        prompt_tokens: Some(11),
        completion_tokens: Some(7),
        cached_tokens: Some(0),
        reasoning_tokens: None,
    };
    let t = store
        .record_reply(
            &r3.id,
            1,
            &MessageId::generate(),
            &ChatReply {
                text: Some("hi".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: Some(u),
            },
        )
        .await
        .unwrap();
    assert_eq!(t.usage, Some(u));

    let new_events = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: Vec::new(),
                agents: None,
                types: None,
            },
            7,
            100,
        )
        .await
        .unwrap();
    let new_cursors: Vec<Cursor> = new_events.events.iter().map(|e| e.cursor).collect();
    assert_eq!(new_cursors, vec![8, 9, 10, 11, 12]);
    assert_eq!(new_events.events[0].kind, EventType::SessionReset);
    assert_eq!(new_events.events[0].run_id, None);
    assert_eq!(new_events.events[0].metadata, None);
    assert_eq!(new_events.events[3].kind, EventType::ModelCompleted);
    assert_eq!(new_events.events[4].kind, EventType::MessageCompleted);
}

#[tokio::test]
async fn model_completed_and_session_reset_events_visibility_and_wakeups() {
    use weftline::types::Usage;

    let (_dir, store) = open_temp_store().await;
    let mut cursor_rx = store.watch_cursor();

    let session = SessionKey {
        plugin: "discord".into(),
        name: "s-ev".into(),
    };

    // reset_session on unknown session returns NotFound and emits nothing.
    let before = *cursor_rx.borrow_and_update();
    assert_eq!(
        store.reset_session(&session).await.unwrap(),
        ResetSession::NotFound
    );
    assert_eq!(*cursor_rx.borrow_and_update(), before);

    // Start a run with metadata so we can check tool-call-only wakeup and busy reset.
    let mut req = new_run("discord", "bot", Some("s-ev"), "req-ev-1");
    req.metadata = Some(json!({ "trace": "t1" }));
    let r1 = create_ok(&store, req).await;
    store.begin_run(&r1.id).await.unwrap();
    store.finish_before(&r1.id).await.unwrap();

    // reset_session while active returns Busy and emits nothing.
    let before_busy = *cursor_rx.borrow_and_update();
    assert_eq!(
        store.reset_session(&session).await.unwrap(),
        ResetSession::Busy
    );
    assert_eq!(*cursor_rx.borrow_and_update(), before_busy);

    // Tool-call-only reply (text: None) emits ONLY model.completed and wakes subscribers.
    let usage_t1 = Usage {
        prompt_tokens: Some(50),
        completion_tokens: Some(10),
        cached_tokens: Some(0),
        reasoning_tokens: Some(4),
    };
    let msg1 = MessageId::generate();
    let t1 = store
        .record_reply(
            &r1.id,
            1,
            &msg1,
            &ChatReply {
                text: None,
                reasoning: None,
                calls: vec![ModelToolCall {
                    id: "c1".into(),
                    name: "svc__op".into(),
                    arguments: "{}".into(),
                }],
                usage: Some(usage_t1),
            },
        )
        .await
        .unwrap();
    assert_eq!(t1.usage, Some(usage_t1));
    let after_t1 = *cursor_rx.borrow_and_update();
    assert!(
        after_t1 > before_busy,
        "watch_cursor must advance when model.completed is the only event"
    );

    // Finish tool and record turn 2 with text + null usage.
    store
        .finish_tool(
            &t1.calls[0].id,
            "svc.op",
            &ToolResult::text(ToolOutcome::Ok, "ok"),
        )
        .await
        .unwrap();
    let msg2 = MessageId::generate();
    let t2 = store
        .record_reply(
            &r1.id,
            2,
            &msg2,
            &ChatReply {
                text: Some("done".into()),
                reasoning: None,
                calls: Vec::new(),
                usage: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(t2.usage, None);
    store.complete_run(&r1.id).await.unwrap();

    // Verify stored turn usage persists in load_run.
    let loaded = store.load_run(&r1.id).await.unwrap();
    assert_eq!(loaded.turns[0].usage, Some(usage_t1));
    assert_eq!(loaded.turns[1].usage, None);

    // Now reset succeeds, emits session.reset, and wakes subscribers.
    let before_reset = *cursor_rx.borrow_and_update();
    assert_eq!(
        store.reset_session(&session).await.unwrap(),
        ResetSession::Done
    );
    let after_reset = *cursor_rx.borrow_and_update();
    assert!(
        after_reset > before_reset,
        "watch_cursor must advance on session.reset"
    );

    // Owner sees both model.completed events and session.reset.
    let own = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: Vec::new(),
                agents: None,
                types: Some(vec![EventType::ModelCompleted, EventType::SessionReset]),
            },
            0,
            100,
        )
        .await
        .unwrap();
    assert_eq!(own.events.len(), 3);
    assert_eq!(own.events[0].kind, EventType::ModelCompleted);
    assert_eq!(own.events[0].run_id, Some(r1.id.clone()));
    assert_eq!(own.events[0].metadata, Some(json!({ "trace": "t1" })));
    assert_eq!(
        own.events[0].data,
        json!({
            "message_id": msg1,
            "turn": 1,
            "usage": {
                "prompt_tokens": 50,
                "completion_tokens": 10,
                "cached_tokens": 0,
                "reasoning_tokens": 4,
            }
        })
    );
    assert_eq!(own.events[1].kind, EventType::ModelCompleted);
    assert_eq!(
        own.events[1].data,
        json!({ "message_id": msg2, "turn": 2, "usage": null })
    );
    assert_eq!(own.events[2].kind, EventType::SessionReset);
    assert_eq!(own.events[2].agent, "bot");
    assert_eq!(own.events[2].session, "discord/s-ev");
    assert_eq!(own.events[2].run_id, None);
    assert_eq!(own.events[2].metadata, None);
    assert_eq!(own.events[2].data, json!({}));

    // Observer of `bot` sees all three, without metadata.
    let observer = store
        .read_events(
            "auditor",
            &EventFilter {
                own: false,
                observe: vec!["bot".into()],
                agents: None,
                types: Some(vec![EventType::ModelCompleted, EventType::SessionReset]),
            },
            0,
            100,
        )
        .await
        .unwrap();
    assert_eq!(observer.events.len(), 3);
    for ev in &observer.events {
        assert_eq!(ev.metadata, None);
    }
    assert_eq!(observer.events[2].kind, EventType::SessionReset);
    assert_eq!(observer.events[2].run_id, None);

    // Other plugin (neither owner nor observing `bot`) sees nothing.
    let other = store
        .read_events(
            "stranger",
            &EventFilter {
                own: true,
                observe: vec!["other-agent".into()],
                agents: None,
                types: None,
            },
            0,
            100,
        )
        .await
        .unwrap();
    assert!(other.events.is_empty());
}

#[tokio::test]
async fn old_database_with_0001_to_0004_upgrades_to_0005_with_existing_hooks() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use weftline::types::{ModelBeforeReason, SessionReplacement};

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy_0004.sqlite");
    let old_migrations_dir = dir.path().join("old_migrations");
    std::fs::create_dir_all(&old_migrations_dir).unwrap();

    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for file in [
        "0001_init.sql",
        "0002_frozen_call_settings.sql",
        "0003_tool_result_images.sql",
        "0004_model_completed_and_session_reset.sql",
    ] {
        std::fs::copy(
            manifest_dir.join("migrations").join(file),
            old_migrations_dir.join(file),
        )
        .unwrap();
    }

    let opts = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();

    let migrator = sqlx::migrate::Migrator::new(old_migrations_dir)
        .await
        .unwrap();
    migrator.run(&pool).await.unwrap();

    // Seed an active run with existing `run.before` and `tool.before` hook rows.
    sqlx::query(
        "INSERT INTO sessions (plugin, name, reset_after_seq) VALUES ('discord', 's-h', 0)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO runs (id, plugin, agent, session_name, request_id, fingerprint, \
                           input_json, context_json, status, before_done) \
         VALUES ('run_h1', 'discord', 'bot', 's-h', 'req_h1', 'fp_h1', \
                 '[{\"type\":\"text\",\"text\":\"hi\"}]', '{}', 'running', 1)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO turns (run_id, turn_number, message_id, text) \
         VALUES ('run_h1', 1, 'msg_h1', 'reply 1')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO tool_calls (id, run_id, turn_number, position, wire_name, raw_arguments, status) \
         VALUES ('call_h1', 'run_h1', 1, 0, 'svc__op', '{}', 'pending')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO hooks (id, run_id, call_id, plugin, point, mode, state, decision_json) \
         VALUES ('hook_rb', 'run_h1', NULL, 'guard', 'run.before', 'gate', 'resolved', '{\"action\":\"continue\"}'), \
                ('hook_tb', 'run_h1', 'call_h1', 'guard', 'tool.before', 'gate', 'calling', NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    // Open with new code -> applies 0005.
    let store = SqliteStore::open(&db_path).await.unwrap();

    // Existing `run.before` and `tool.before` slots still return their existing hook IDs & states.
    let rb = store
        .open_hook(&HookSlot {
            run_id: RunId("run_h1".into()),
            call_id: None,
            turn_number: None,
            reason: None,
            plugin: "guard".into(),
            point: HookPoint::RunBefore,
            mode: HookMode::Gate,
        })
        .await
        .unwrap();
    assert_eq!(rb.id, HookId("hook_rb".into()));
    assert_eq!(rb.state, HookState::Resolved(HookDecision::Continue));

    let tb = store
        .open_hook(&HookSlot {
            run_id: RunId("run_h1".into()),
            call_id: Some(CallId("call_h1".into())),
            turn_number: None,
            reason: None,
            plugin: "guard".into(),
            point: HookPoint::ToolBefore,
            mode: HookMode::Gate,
        })
        .await
        .unwrap();
    assert_eq!(tb.id, HookId("hook_tb".into()));
    assert_eq!(tb.state, HookState::Calling);

    // New `model.before` slots are unique per (turn_number, reason).
    let mb_t1 = store
        .open_hook(&HookSlot {
            run_id: RunId("run_h1".into()),
            call_id: None,
            turn_number: Some(1),
            reason: Some(ModelBeforeReason::Turn),
            plugin: "compactor".into(),
            point: HookPoint::ModelBefore,
            mode: HookMode::Mutate,
        })
        .await
        .unwrap();
    let mb_t1_tl = store
        .open_hook(&HookSlot {
            run_id: RunId("run_h1".into()),
            call_id: None,
            turn_number: Some(1),
            reason: Some(ModelBeforeReason::TooLong),
            plugin: "compactor".into(),
            point: HookPoint::ModelBefore,
            mode: HookMode::Mutate,
        })
        .await
        .unwrap();
    let mb_t2 = store
        .open_hook(&HookSlot {
            run_id: RunId("run_h1".into()),
            call_id: None,
            turn_number: Some(2),
            reason: Some(ModelBeforeReason::Turn),
            plugin: "compactor".into(),
            point: HookPoint::ModelBefore,
            mode: HookMode::Mutate,
        })
        .await
        .unwrap();
    assert_ne!(mb_t1.id, mb_t1_tl.id);
    assert_ne!(mb_t1.id, mb_t2.id);
    assert_ne!(mb_t1_tl.id, mb_t2.id);

    // Storing a replacement commits with the hook's answered mark, persists across reopen,
    // and is cleared by `reset_session`.
    let rep = SessionReplacement {
        through_message_id: MessageId("msg_h1".into()),
        through_run_seq: 1,
        through_turn_number: 1,
        text: "summary".into(),
    };
    store
        .finish_model_before(&mb_t1.id, Some(&rep))
        .await
        .unwrap();
    let session = SessionKey {
        plugin: "discord".into(),
        name: "s-h".into(),
    };
    assert_eq!(
        store.session_replacement(&session).await.unwrap(),
        Some(rep.clone())
    );
    let mb_t1_again = store
        .open_hook(&HookSlot {
            run_id: RunId("run_h1".into()),
            call_id: None,
            turn_number: Some(1),
            reason: Some(ModelBeforeReason::Turn),
            plugin: "compactor".into(),
            point: HookPoint::ModelBefore,
            mode: HookMode::Mutate,
        })
        .await
        .unwrap();
    assert_eq!(mb_t1_again.id, mb_t1.id);
    assert_eq!(
        mb_t1_again.state,
        HookState::Resolved(HookDecision::Continue)
    );

    // Finish the run and reset the session -> replacement is cleared.
    store
        .finish_tool(
            &CallId("call_h1".into()),
            "svc.op",
            &ToolResult::text(ToolOutcome::Ok, "ok"),
        )
        .await
        .unwrap();
    store.complete_run(&RunId("run_h1".into())).await.unwrap();
    assert_eq!(
        store.reset_session(&session).await.unwrap(),
        ResetSession::Done
    );
    assert_eq!(store.session_replacement(&session).await.unwrap(), None);
}

#[tokio::test]
async fn old_database_with_0001_to_0005_upgrades_to_0006() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use weftline::ports::SteerPolicy;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy_0005.sqlite");
    let old_migrations_dir = dir.path().join("old_migrations");
    std::fs::create_dir_all(&old_migrations_dir).unwrap();

    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for file in [
        "0001_init.sql",
        "0002_frozen_call_settings.sql",
        "0003_tool_result_images.sql",
        "0004_model_completed_and_session_reset.sql",
        "0005_model_before.sql",
    ] {
        std::fs::copy(
            manifest_dir.join("migrations").join(file),
            old_migrations_dir.join(file),
        )
        .unwrap();
    }

    let opts = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();

    let migrator = sqlx::migrate::Migrator::new(old_migrations_dir)
        .await
        .unwrap();
    migrator.run(&pool).await.unwrap();

    sqlx::query("INSERT INTO sessions (plugin, name, reset_after_seq) VALUES ('discord', 's5', 0)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO runs (id, plugin, agent, session_name, request_id, fingerprint, \
                           input_json, context_json, status, before_done) \
         VALUES ('run_s5', 'discord', 'bot', 's5', 'req_s5', 'fp_s5', \
                 '[{\"type\":\"text\",\"text\":\"hi\"}]', '{}', 'running', 1)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    // Open with new code -> applies 0006 cleanly and steering works on the upgraded DB.
    let store = SqliteStore::open(&db_path).await.unwrap();
    let mut steer_req = new_run("discord", "bot", Some("s5"), "steer_s5");
    steer_req.when_busy = WhenBusy::Steer;
    let res = store
        .create_run(
            steer_req,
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
    assert_eq!(
        res,
        CreateRun::Steered {
            run_id: RunId("run_s5".into()),
            status: RunStatus::Running,
        }
    );
    let delivered = store
        .deliver_steered(&RunId("run_s5".into()), 1)
        .await
        .unwrap();
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].delivered_turn, Some(1));
}

#[tokio::test]
async fn steer_fallbacks_limits_dedup_complete_race_and_event_visibility() {
    use weftline::ports::SteerPolicy;
    use weftline::types::MAX_PENDING_STEERED;

    let (_dir, store) = open_temp_store().await;
    let allow_steer = Some(SteerPolicy {
        has_run_before_gate: false,
        max_turns: 4,
        model_vision: false,
    });

    // 1. Idle session: steer falls back to queue (Created).
    let mut r_idle = new_run("discord", "bot", Some("s-st"), "st-idle");
    r_idle.when_busy = WhenBusy::Steer;
    r_idle.context.insert(
        ContextKey::new("discord", "user"),
        ContextValue::Text("alice".into()),
    );
    r_idle.metadata = Some(json!({ "run_meta": true }));
    let CreateRun::Created(run1) = store
        .create_run(r_idle.clone(), 100, &[], allow_steer)
        .await
        .unwrap()
    else {
        panic!("idle session must create new run");
    };
    // Duplicate of a steer request that fell back to queue returns Duplicate { steered: Some(false) }.
    assert_eq!(
        store
            .create_run(r_idle.clone(), 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Duplicate {
            run_id: run1.id.clone(),
            status: RunStatus::Queued,
            steered: Some(false),
        }
    );
    // Conflict when same request_id is reused with different fingerprint (e.g. queue vs steer).
    let mut conflict_q = r_idle.clone();
    conflict_q.when_busy = WhenBusy::Queue;
    conflict_q.fingerprint = "different-fp".into();
    assert_eq!(
        store
            .create_run(conflict_q, 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Conflict
    );

    // Move run1 to Running.
    store.begin_run(&run1.id).await.unwrap();
    store.finish_before(&run1.id).await.unwrap();

    // 2. Fallback checks while run1 is Running:
    // (a) other agent -> Created (queued)
    let mut other_agent = new_run("discord", "other-bot", Some("s-st"), "fb-agent");
    other_agent.when_busy = WhenBusy::Steer;
    other_agent.context = r_idle.context.clone();
    assert!(matches!(
        store
            .create_run(other_agent, 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // (b) other context -> Created (queued)
    let mut other_ctx = new_run("discord", "bot", Some("s-st"), "fb-ctx");
    other_ctx.when_busy = WhenBusy::Steer;
    other_ctx.context.insert(
        ContextKey::new("discord", "user"),
        ContextValue::Text("bob".into()),
    );
    assert!(matches!(
        store
            .create_run(other_ctx, 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // (c) run.before gate configured -> Created (queued)
    let mut gate_req = new_run("discord", "bot", Some("s-st"), "fb-gate");
    gate_req.when_busy = WhenBusy::Steer;
    gate_req.context = r_idle.context.clone();
    assert!(matches!(
        store
            .create_run(
                gate_req,
                100,
                &[],
                Some(SteerPolicy {
                    has_run_before_gate: true,
                    max_turns: 4,
                    model_vision: false,
                }),
            )
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // (d) turn limit: with 3 stored turns and max_turns = 4, 3 + 2 > 4 -> falls back to queue.
    // First test steering succeeds when stored_turns = 0 (0 + 2 <= 4), up to 32 pending!
    let mut first_steer_req = None;
    for i in 0..MAX_PENDING_STEERED {
        let mut sreq = new_run("discord", "bot", Some("s-st"), &format!("st-{i}"));
        sreq.when_busy = WhenBusy::Steer;
        sreq.context = r_idle.context.clone();
        sreq.input = vec![InputPart::Text {
            text: format!("steer-msg-{i}"),
        }];
        sreq.metadata = Some(json!({ "steer_idx": i }));
        if i == 0 {
            first_steer_req = Some(sreq.clone());
        }
        assert_eq!(
            store.create_run(sreq, 100, &[], allow_steer).await.unwrap(),
            CreateRun::Steered {
                run_id: run1.id.clone(),
                status: RunStatus::Running,
            }
        );
    }
    // 33rd pending returns Overloaded and does NOT consume request_id!
    let mut over_req = new_run("discord", "bot", Some("s-st"), "st-33");
    over_req.when_busy = WhenBusy::Steer;
    over_req.context = r_idle.context.clone();
    assert_eq!(
        store
            .create_run(over_req.clone(), 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Overloaded
    );

    // Duplicate of an already-accepted steered request works EVEN when 32 are pending!
    let s0 = first_steer_req.unwrap();
    assert_eq!(
        store
            .create_run(s0.clone(), 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Duplicate {
            run_id: run1.id.clone(),
            status: RunStatus::Running,
            steered: Some(true),
        }
    );
    // Conflict when same steered request_id has different payload (steer vs queue).
    let mut s0_conflict = s0.clone();
    s0_conflict.fingerprint = "changed".into();
    assert_eq!(
        store
            .create_run(s0_conflict, 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Conflict
    );

    // complete_run MUST reject with StaleState while steered messages are pending!
    assert!(matches!(
        store.complete_run(&run1.id).await,
        Err(StoreError::StaleState(_))
    ));

    // Deliver all 32 steered messages for turn 1 -> emits 32 run.steered events in order.
    let delivered = store.deliver_steered(&run1.id, 1).await.unwrap();
    assert_eq!(delivered.len(), MAX_PENDING_STEERED);
    // Calling deliver_steered again is a no-op (never repeated or renumbered).
    assert!(store.deliver_steered(&run1.id, 2).await.unwrap().is_empty());

    // Now st-33 can be accepted (since it was never consumed when Overloaded!).
    assert_eq!(
        store
            .create_run(over_req, 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Steered {
            run_id: run1.id.clone(),
            status: RunStatus::Running,
        }
    );
    store.deliver_steered(&run1.id, 2).await.unwrap();

    // Verify own vs observer view of run.steered events!
    let own = store
        .read_events(
            "discord",
            &EventFilter {
                own: true,
                observe: Vec::new(),
                agents: None,
                types: Some(vec![EventType::RunSteered]),
            },
            0,
            100,
        )
        .await
        .unwrap();
    assert_eq!(own.events.len(), 33);
    assert_eq!(
        own.events[0].data,
        json!({ "request_id": "st-0", "turn": 1 })
    );
    assert_eq!(own.events[0].metadata, Some(json!({ "steer_idx": 0 })));
    assert_eq!(
        own.events[32].data,
        json!({ "request_id": "st-33", "turn": 2 })
    );
    assert_eq!(own.events[32].metadata, None);

    let obs = store
        .read_events(
            "auditor",
            &EventFilter {
                own: false,
                observe: vec!["bot".into()],
                agents: None,
                types: Some(vec![EventType::RunSteered]),
            },
            0,
            100,
        )
        .await
        .unwrap();
    assert_eq!(obs.events.len(), 33);
    assert_eq!(obs.events[0].data, json!({ "turn": 1 }));
    assert_eq!(obs.events[0].metadata, None);

    // Record turns 1 and 2, complete run1, then verify duplicate of s0 STILL returns
    // Duplicate { status: Completed, steered: Some(true) } after the run finished!
    for t in [1u32, 2u32] {
        store
            .record_reply(
                &run1.id,
                t,
                &MessageId::generate(),
                &ChatReply {
                    text: Some(format!("reply-{t}")),
                    reasoning: None,
                    calls: Vec::new(),
                    usage: None,
                },
            )
            .await
            .unwrap();
    }
    store.complete_run(&run1.id).await.unwrap();

    assert_eq!(
        store.create_run(s0, 100, &[], allow_steer).await.unwrap(),
        CreateRun::Duplicate {
            run_id: run1.id.clone(),
            status: RunStatus::Completed,
            steered: Some(true),
        }
    );

    // (e) cancelling run is never steered (falls back to queue).
    let r_canc = create_ok(&store, new_run("discord", "bot", Some("s-canc"), "c-1")).await;
    store.begin_run(&r_canc.id).await.unwrap();
    assert_eq!(
        store.request_cancel("discord", &r_canc.id).await.unwrap(),
        CancelRun::Cancelling
    );
    let mut steer_canc = new_run("discord", "bot", Some("s-canc"), "c-steer");
    steer_canc.when_busy = WhenBusy::Steer;
    assert!(matches!(
        store
            .create_run(steer_canc, 100, &[], allow_steer)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));
}

#[tokio::test]
async fn old_database_with_0001_to_0006_upgrades_to_0007() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use weftline::ports::{SteerPolicy, UploadBlob};

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy_0006.sqlite");
    let old_migrations_dir = dir.path().join("old_migrations");
    std::fs::create_dir_all(&old_migrations_dir).unwrap();

    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for file in [
        "0001_init.sql",
        "0002_frozen_call_settings.sql",
        "0003_tool_result_images.sql",
        "0004_model_completed_and_session_reset.sql",
        "0005_model_before.sql",
        "0006_steering.sql",
    ] {
        std::fs::copy(
            manifest_dir.join("migrations").join(file),
            old_migrations_dir.join(file),
        )
        .unwrap();
    }

    let opts = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();
    let migrator = sqlx::migrate::Migrator::new(old_migrations_dir)
        .await
        .unwrap();
    migrator.run(&pool).await.unwrap();
    pool.close().await;

    // Open with new code -> applies 0007 cleanly and blob upload + image input work.
    let store = SqliteStore::open(&db_path).await.unwrap();
    let png = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 1, 2];
    let UploadBlob::Created(meta) = store
        .upload_blob("discord", "image/png", png.clone(), Utc::now())
        .await
        .unwrap()
    else {
        panic!("expected Created");
    };
    assert_eq!(meta.mime_type, "image/png");
    assert_eq!(meta.size, png.len());

    let mut req = new_run("discord", "bot", Some("s7"), "req-img-7");
    req.input = vec![InputPart::Image {
        blob_id: meta.blob_id.clone(),
    }];
    let res = store
        .create_run(
            req,
            100,
            &[],
            Some(SteerPolicy {
                has_run_before_gate: false,
                max_turns: 10,
                model_vision: true,
            }),
        )
        .await
        .unwrap();
    assert!(matches!(res, CreateRun::Created(_)));
}

#[tokio::test]
async fn blob_upload_limits_expiry_ownership_vision_dedup_and_reuse() {
    use chrono::Duration as ChronoDuration;
    use weftline::ports::{SteerPolicy, UploadBlob};
    use weftline::types::{BLOB_TTL_SECS, BlobId};

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("blobs.sqlite");
    let store = SqliteStore::open(&db_path).await.unwrap();

    let vision_on = Some(SteerPolicy {
        has_run_before_gate: false,
        max_turns: 10,
        model_vision: true,
    });
    let vision_off = Some(SteerPolicy {
        has_run_before_gate: false,
        max_turns: 10,
        model_vision: false,
    });

    let now = Utc::now();
    let expired_ts = now - ChronoDuration::seconds(BLOB_TTL_SECS + 5);

    // 1. Expired unused blob is rejected on use with BlobNotFound even before pruning.
    let UploadBlob::Created(exp_meta) = store
        .upload_blob("discord", "image/png", vec![1, 2, 3, 4], expired_ts)
        .await
        .unwrap()
    else {
        panic!("expected Created");
    };
    let mut use_exp = new_run("discord", "bot", Some("s-exp"), "req-exp-not-consumed");
    use_exp.input = vec![InputPart::Image {
        blob_id: exp_meta.blob_id.clone(),
    }];
    assert_eq!(
        store
            .create_run(use_exp.clone(), 100, &[], vision_on)
            .await
            .unwrap(),
        CreateRun::BlobNotFound
    );

    // 2. Unknown and foreign blobs return identical BlobNotFound and do NOT consume request_id.
    let UploadBlob::Created(other_meta) = store
        .upload_blob("other", "image/jpeg", vec![5, 6, 7], now)
        .await
        .unwrap()
    else {
        panic!("expected Created");
    };
    let mut use_foreign = new_run("discord", "bot", Some("s-exp"), "req-exp-not-consumed");
    use_foreign.input = vec![InputPart::Image {
        blob_id: other_meta.blob_id.clone(),
    }];
    assert_eq!(
        store
            .create_run(use_foreign, 100, &[], vision_on)
            .await
            .unwrap(),
        CreateRun::BlobNotFound
    );

    let mut use_unknown = new_run("discord", "bot", Some("s-exp"), "req-exp-not-consumed");
    use_unknown.input = vec![InputPart::Image {
        blob_id: BlobId("blob_missing".into()),
    }];
    assert_eq!(
        store
            .create_run(use_unknown, 100, &[], vision_on)
            .await
            .unwrap(),
        CreateRun::BlobNotFound
    );

    // 3. Valid blob with vision: false returns VisionDisabled and does NOT consume request_id.
    let UploadBlob::Created(valid_meta) = store
        .upload_blob("discord", "image/png", vec![10, 20, 30, 40], now)
        .await
        .unwrap()
    else {
        panic!("expected Created");
    };
    let mut valid_req = new_run("discord", "bot", Some("s-exp"), "req-exp-not-consumed");
    valid_req.input = vec![InputPart::Image {
        blob_id: valid_meta.blob_id.clone(),
    }];
    assert_eq!(
        store
            .create_run(valid_req.clone(), 100, &[], vision_off)
            .await
            .unwrap(),
        CreateRun::VisionDisabled
    );

    // 4. Retrying the exact same request_id with vision: true succeeds (request_id was not consumed).
    let CreateRun::Created(run1) = store
        .create_run(valid_req.clone(), 100, &[], vision_on)
        .await
        .unwrap()
    else {
        panic!("expected Created after prior rejections");
    };

    // 5. Retrying the accepted request_id AFTER vision is turned off still returns Duplicate!
    assert_eq!(
        store
            .create_run(valid_req.clone(), 100, &[], vision_off)
            .await
            .unwrap(),
        CreateRun::Duplicate {
            run_id: run1.id.clone(),
            status: RunStatus::Queued,
            steered: None,
        }
    );

    // 6. Reusing the same used blob across another run by the same plugin works.
    let mut reuse_req = new_run("discord", "bot", Some("s-exp"), "req-reuse-1");
    reuse_req.input = vec![InputPart::Image {
        blob_id: valid_meta.blob_id.clone(),
    }];
    assert!(matches!(
        store
            .create_run(reuse_req, 100, &[], vision_on)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // 7. Used blob never expires (even if created_at is > 1h old) and survives startup pruning!
    // Also insert a fresh expired unused blob to verify startup pruning deletes ONLY unused expired blobs.
    let UploadBlob::Created(startup_exp) = store
        .upload_blob("discord", "image/webp", vec![9, 9, 9], expired_ts)
        .await
        .unwrap()
    else {
        panic!("expected Created");
    };
    drop(store);

    // Backdate valid_meta (used=1) to >1h ago and reopen store -> startup prunes startup_exp, keeps valid_meta.
    {
        use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(SqliteConnectOptions::new().filename(&db_path))
            .await
            .unwrap();
        sqlx::query("UPDATE blobs SET created_at = ?1 WHERE id = ?2")
            .bind(expired_ts.to_rfc3339())
            .bind(valid_meta.blob_id.as_str())
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
    }

    let store = SqliteStore::open(&db_path).await.unwrap();
    let metas = store
        .blob_metadata(&[valid_meta.blob_id.clone(), startup_exp.blob_id.clone()])
        .await
        .unwrap();
    assert!(
        metas.contains_key(&valid_meta.blob_id),
        "used blob must survive startup pruning"
    );
    assert!(
        !metas.contains_key(&startup_exp.blob_id),
        "expired unused blob must be pruned on startup"
    );

    // Used blob backdated >1h can still be reused by the same plugin!
    let mut reuse_old = new_run("discord", "bot", Some("s-exp"), "req-reuse-old");
    reuse_old.input = vec![InputPart::Image {
        blob_id: valid_meta.blob_id.clone(),
    }];
    assert!(matches!(
        store
            .create_run(reuse_old, 100, &[], vision_on)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));

    // 8. 100 MiB unused limit per plugin: expired unused blobs do NOT count,
    // used blobs do NOT count, and other plugins have independent quotas.
    const MIB: usize = 1024 * 1024;
    // Upload 10 expired blobs of 5 MiB each (50 MiB total, expired) -> should not count!
    for _ in 0..10 {
        let res = store
            .upload_blob("quota", "image/png", vec![0u8; 5 * MIB], expired_ts)
            .await
            .unwrap();
        assert!(matches!(res, UploadBlob::Created(_)));
    }
    // Upload 20 fresh blobs of 5 MiB each (100 MiB exact) -> all succeed!
    let mut quota_ids = Vec::new();
    for _ in 0..20 {
        let UploadBlob::Created(m) = store
            .upload_blob("quota", "image/png", vec![0u8; 5 * MIB], now)
            .await
            .unwrap()
        else {
            panic!("expected Created within 100 MiB");
        };
        quota_ids.push(m.blob_id);
    }
    // 21st upload (even 1 byte) for "quota" fails with Overloaded!
    assert_eq!(
        store
            .upload_blob("quota", "image/png", vec![1u8], now)
            .await
            .unwrap(),
        UploadBlob::Overloaded
    );
    // Another plugin is unaffected!
    assert!(matches!(
        store
            .upload_blob("other", "image/png", vec![1u8], now)
            .await
            .unwrap(),
        UploadBlob::Created(_)
    ));
    // Using one of "quota"'s 5 MiB blobs frees 5 MiB of unused quota!
    let mut use_quota = new_run("quota", "bot", Some("s-q"), "req-q-1");
    use_quota.input = vec![InputPart::Image {
        blob_id: quota_ids[0].clone(),
    }];
    assert!(matches!(
        store
            .create_run(use_quota, 100, &[], vision_on)
            .await
            .unwrap(),
        CreateRun::Created(_)
    ));
    assert!(matches!(
        store
            .upload_blob("quota", "image/png", vec![0u8; 5 * MIB], now)
            .await
            .unwrap(),
        UploadBlob::Created(_)
    ));
}
