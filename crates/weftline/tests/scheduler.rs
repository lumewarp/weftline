use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use testkit::wait_until;
use tokio::sync::{Barrier, Notify, oneshot};
use tokio_util::sync::CancellationToken;
use weftline::ports::{RunExecutor, RunExit, Scheduler};
use weftline::scheduler::FairScheduler;
use weftline::settings::{LimitSettings, PerContextLimit};
use weftline::types::{
    Context, ContextKey, ContextValue, InputPart, Run, RunId, RunStatus, SessionKey,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

fn default_limits() -> LimitSettings {
    LimitSettings {
        llm_concurrency: 8,
        llm_reserve: BTreeMap::new(),
        queue_max: 200,
        per_context: vec![],
        tool_concurrency: BTreeMap::new(),
    }
}

fn sess(name: &str) -> SessionKey {
    SessionKey {
        plugin: "p".into(),
        name: name.into(),
    }
}

fn make_run(id: &str, seq: i64, session: &str, status: RunStatus) -> Run {
    Run {
        id: RunId(id.into()),
        seq,
        agent: "agent".into(),
        session: sess(session),
        input: vec![InputPart::Text { text: "hi".into() }],
        context: Context::new(),
        status,
    }
}

fn with_ctx(mut run: Run, pairs: &[(&str, &str)]) -> Run {
    for (k, v) in pairs {
        run.context
            .insert(ContextKey((*k).into()), ContextValue::Text((*v).into()));
    }
    run
}

/// Scriptable test executor. Each run execution pops its next action from
/// `scripts[run_id]`, or finishes immediately if none is scripted.
enum Step {
    Finish,
    Panic(&'static str),
    /// Notify `started`, wait for `release` (or return `Finish` if `on_cancel` is true and token fires), then yield exit.
    Block {
        started: Option<oneshot::Sender<CancellationToken>>,
        release: oneshot::Receiver<RunExit>,
        exit_on_cancel: bool,
    },
}

struct ScriptedExecutor {
    scripts: Mutex<HashMap<RunId, VecDeque<Step>>>,
    started_order: Mutex<Vec<RunId>>,
    active_by_session: Mutex<HashMap<SessionKey, usize>>,
    active_total: AtomicUsize,
    max_active_total: AtomicUsize,
    executions_by_run: Mutex<HashMap<RunId, usize>>,
    changed: Notify,
}

impl ScriptedExecutor {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(HashMap::new()),
            started_order: Mutex::new(Vec::new()),
            active_by_session: Mutex::new(HashMap::new()),
            active_total: AtomicUsize::new(0),
            max_active_total: AtomicUsize::new(0),
            executions_by_run: Mutex::new(HashMap::new()),
            changed: Notify::new(),
        })
    }

    fn push_step(&self, run_id: &str, step: Step) {
        self.scripts
            .lock()
            .unwrap()
            .entry(RunId(run_id.into()))
            .or_default()
            .push_back(step);
    }

    fn block(
        &self,
        run_id: &str,
    ) -> (
        oneshot::Receiver<CancellationToken>,
        oneshot::Sender<RunExit>,
    ) {
        let (st_tx, st_rx) = oneshot::channel();
        let (rel_tx, rel_rx) = oneshot::channel();
        self.push_step(
            run_id,
            Step::Block {
                started: Some(st_tx),
                release: rel_rx,
                exit_on_cancel: false,
            },
        );
        (st_rx, rel_tx)
    }

    fn started_ids(&self) -> Vec<String> {
        self.started_order
            .lock()
            .unwrap()
            .iter()
            .map(|id| id.0.clone())
            .collect()
    }

    fn exec_count(&self, run_id: &str) -> usize {
        self.executions_by_run
            .lock()
            .unwrap()
            .get(&RunId(run_id.into()))
            .copied()
            .unwrap_or(0)
    }
}

#[async_trait]
impl RunExecutor for ScriptedExecutor {
    async fn execute(&self, run: Run, cancel: CancellationToken) -> RunExit {
        // Track concurrency invariants.
        {
            let mut by_sess = self.active_by_session.lock().unwrap();
            let count = by_sess.entry(run.session.clone()).or_insert(0);
            *count += 1;
            assert_eq!(
                *count, 1,
                "concurrent execution in same session {}",
                run.session
            );
        }
        let cur = self.active_total.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active_total.fetch_max(cur, Ordering::SeqCst);

        {
            let mut execs = self.executions_by_run.lock().unwrap();
            *execs.entry(run.id.clone()).or_insert(0) += 1;
        }
        self.started_order.lock().unwrap().push(run.id.clone());
        self.changed.notify_waiters();

        struct Guard<'a> {
            exec: &'a ScriptedExecutor,
            session: SessionKey,
        }
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.exec.active_total.fetch_sub(1, Ordering::SeqCst);
                let mut by_sess = self.exec.active_by_session.lock().unwrap();
                if let Some(c) = by_sess.get_mut(&self.session) {
                    *c -= 1;
                    if *c == 0 {
                        by_sess.remove(&self.session);
                    }
                }
                self.exec.changed.notify_waiters();
            }
        }
        let _guard = Guard {
            exec: self,
            session: run.session.clone(),
        };

        let step = self
            .scripts
            .lock()
            .unwrap()
            .get_mut(&run.id)
            .and_then(VecDeque::pop_front)
            .unwrap_or(Step::Finish);

        match step {
            Step::Finish => RunExit::Finished,
            Step::Panic(msg) => panic!("{msg}"),
            Step::Block {
                started,
                release,
                exit_on_cancel,
            } => {
                if let Some(tx) = started {
                    let _ = tx.send(cancel.clone());
                }
                if exit_on_cancel {
                    tokio::select! {
                        res = release => res.unwrap_or(RunExit::Finished),
                        () = cancel.cancelled() => RunExit::Finished,
                    }
                } else {
                    release.await.unwrap_or(RunExit::Finished)
                }
            }
        }
    }
}

#[tokio::test]
async fn nothing_executes_before_start() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let sched = FairScheduler::new(&default_limits());
        let exec = ScriptedExecutor::new();

        sched.submit(make_run("r1", 1, "s1", RunStatus::Queued));
        sched.submit(make_run("r2", 2, "s2", RunStatus::Queued));
        tokio::task::yield_now().await;
        assert!(exec.started_ids().is_empty());

        sched.start(exec.clone());
        wait_until(Duration::from_secs(2), "r1 and r2 started", || {
            let exec = exec.clone();
            async move { (exec.started_ids().len() == 2).then_some(()) }
        })
        .await;
        sched.shutdown(Duration::from_secs(1)).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn per_session_strict_seq_order_and_one_at_a_time() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let sched = FairScheduler::new(&default_limits());
        let exec = ScriptedExecutor::new();

        // Submit out of seq order before start; must run strictly in seq order.
        let (st1, rel1) = exec.block("r1");
        let (st2, rel2) = exec.block("r2");
        let (st3, rel3) = exec.block("r3");

        sched.submit(make_run("r3", 30, "s1", RunStatus::Queued));
        sched.submit(make_run("r1", 10, "s1", RunStatus::Queued));
        sched.submit(make_run("r2", 20, "s1", RunStatus::Queued));
        sched.start(exec.clone());

        let _ = st1.await.unwrap();
        assert_eq!(exec.started_ids(), vec!["r1"]);

        rel1.send(RunExit::Finished).unwrap();
        let _ = st2.await.unwrap();
        assert_eq!(exec.started_ids(), vec!["r1", "r2"]);

        rel2.send(RunExit::Finished).unwrap();
        let _ = st3.await.unwrap();
        assert_eq!(exec.started_ids(), vec!["r1", "r2", "r3"]);

        rel3.send(RunExit::Finished).unwrap();
        sched.shutdown(Duration::from_secs(1)).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn different_sessions_run_concurrently_without_global_limit() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let sched = FairScheduler::new(&default_limits());
        let exec = ScriptedExecutor::new();
        sched.start(exec.clone());

        let mut started = Vec::new();
        let mut releases = Vec::new();
        for i in 0..12 {
            let id = format!("r{i}");
            let (st, rel) = exec.block(&id);
            started.push(st);
            releases.push(rel);
            sched.submit(make_run(&id, i + 1, &format!("s{i}"), RunStatus::Queued));
        }

        for st in started {
            let _ = st.await.unwrap();
        }
        assert_eq!(exec.active_total.load(Ordering::SeqCst), 12);
        assert_eq!(exec.max_active_total.load(Ordering::SeqCst), 12);

        for rel in releases {
            let _ = rel.send(RunExit::Finished);
        }
        sched.shutdown(Duration::from_secs(1)).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn per_context_limits_suspend_frees_slot_multiple_limits_and_skip_over_blocked() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.per_context = vec![
            PerContextLimit {
                key: ContextKey("p.user".into()),
                running: 1,
                queued: 10,
            },
            PerContextLimit {
                key: ContextKey("p.guild".into()),
                running: 2,
                queued: 10,
            },
        ];
        let sched = FairScheduler::new(&limits);
        let exec = ScriptedExecutor::new();

        // u1/g1 starts, u1/g2 must wait (user limit=1), u2/g1 starts, u3/g1 must wait (guild limit=2),
        // no_ctx starts immediately (no key -> unlimited), u4/g2 starts (skips over blocked u1/g2 and u3/g1!).
        let (st_a, rel_a) = exec.block("a");
        let (st_b, rel_b) = exec.block("b");
        let (st_c, rel_c) = exec.block("c");
        let (st_d, rel_d) = exec.block("d");
        let (st_no_ctx, rel_no_ctx) = exec.block("no_ctx");
        let (st_skip, rel_skip) = exec.block("skip");

        sched.submit(with_ctx(
            make_run("a", 1, "sa", RunStatus::Queued),
            &[("p.user", "u1"), ("p.guild", "g1")],
        ));
        sched.submit(with_ctx(
            make_run("b", 2, "sb", RunStatus::Queued),
            &[("p.user", "u1"), ("p.guild", "g2")],
        ));
        sched.submit(with_ctx(
            make_run("c", 3, "sc", RunStatus::Queued),
            &[("p.user", "u2"), ("p.guild", "g1")],
        ));
        sched.submit(with_ctx(
            make_run("d", 4, "sd", RunStatus::Queued),
            &[("p.user", "u3"), ("p.guild", "g1")],
        ));
        sched.submit(make_run("no_ctx", 5, "s_no", RunStatus::Queued));
        sched.submit(with_ctx(
            make_run("skip", 6, "s_skip", RunStatus::Queued),
            &[("p.user", "u4"), ("p.guild", "g2")],
        ));

        sched.start(exec.clone());

        let _ = st_a.await.unwrap();
        let _ = st_c.await.unwrap();
        let _ = st_no_ctx.await.unwrap();
        let _ = st_skip.await.unwrap();
        assert_eq!(exec.active_total.load(Ordering::SeqCst), 4);
        assert_eq!(exec.exec_count("b"), 0);
        assert_eq!(exec.exec_count("d"), 0);

        // Suspend `a` (u1/g1): frees BOTH u1 and g1 slots, so `b` (u1/g2) and `d` (u3/g1) BOTH start!
        // Meanwhile, queue a second run `a2` in session `sa` to verify suspended `a` still holds `sa`.
        sched.submit(make_run("a2", 7, "sa", RunStatus::Queued));
        rel_a.send(RunExit::Suspended).unwrap();

        let _ = st_b.await.unwrap();
        let _ = st_d.await.unwrap();
        assert_eq!(
            exec.exec_count("a2"),
            0,
            "suspended run must hold its session"
        );

        // Resume `a` while `b` (u1) and `d` (g1) are running: `a` must wait for BOTH u1 and g1!
        let (st_a_res, rel_a_res) = exec.block("a");
        sched.submit(with_ctx(
            make_run("a", 1, "sa", RunStatus::Resuming),
            &[("p.user", "u1"), ("p.guild", "g1")],
        ));
        tokio::task::yield_now().await;
        assert_eq!(
            exec.exec_count("a"),
            1,
            "resuming run needs per_context room again"
        );

        // Free u1 (`b`), g1 is still full (`c` and `d` both use g1).
        rel_b.send(RunExit::Finished).unwrap();
        wait_until(Duration::from_secs(2), "b exited", || {
            let exec = exec.clone();
            async move { (exec.active_total.load(Ordering::SeqCst) == 4).then_some(()) }
        })
        .await;
        assert_eq!(exec.exec_count("a"), 1, "still blocked by g1");

        // Free g1 (`c`): now `a` resumes!
        rel_c.send(RunExit::Finished).unwrap();
        let _ = st_a_res.await.unwrap();

        // Finish `a` -> `a2` now runs!
        let (st_a2, rel_a2) = exec.block("a2");
        rel_a_res.send(RunExit::Finished).unwrap();
        let _ = st_a2.await.unwrap();

        rel_a2.send(RunExit::Finished).unwrap();
        rel_d.send(RunExit::Finished).unwrap();
        rel_no_ctx.send(RunExit::Finished).unwrap();
        rel_skip.send(RunExit::Finished).unwrap();
        sched.shutdown(Duration::from_secs(1)).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn priority_order_cancelling_running_resuming_before_queued() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.per_context = vec![PerContextLimit {
            key: ContextKey("p.k".into()),
            running: 1,
            queued: 10,
        }];
        let sched = FairScheduler::new(&limits);
        let exec = ScriptedExecutor::new();

        sched.submit(with_ctx(
            make_run("q_low", 1, "s1", RunStatus::Queued),
            &[("p.k", "v")],
        ));
        sched.submit(with_ctx(
            make_run("res_5", 5, "s2", RunStatus::Resuming),
            &[("p.k", "v")],
        ));
        sched.submit(with_ctx(
            make_run("run_3", 3, "s3", RunStatus::Running),
            &[("p.k", "v")],
        ));
        sched.submit(with_ctx(
            make_run("can_4", 4, "s4", RunStatus::Cancelling),
            &[("p.k", "v")],
        ));
        sched.submit(with_ctx(
            make_run("q_2", 2, "s5", RunStatus::Queued),
            &[("p.k", "v")],
        ));

        sched.start(exec.clone());
        wait_until(Duration::from_secs(2), "all 5 runs finished", || {
            let exec = exec.clone();
            async move {
                (exec.started_ids().len() == 5 && exec.active_total.load(Ordering::SeqCst) == 0)
                    .then_some(())
            }
        })
        .await;

        assert_eq!(
            exec.started_ids(),
            vec!["run_3", "can_4", "res_5", "q_low", "q_2"]
        );
        sched.shutdown(Duration::from_secs(1)).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn resume_race_before_suspended_return_and_duplicate_submit() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let sched = FairScheduler::new(&default_limits());
        let exec = ScriptedExecutor::new();
        sched.start(exec.clone());

        let (st1, rel1) = exec.block("r1");
        let (st2, rel2) = exec.block("r1");

        let r1 = make_run("r1", 1, "s1", RunStatus::Queued);
        sched.submit(r1.clone());
        let _ = st1.await.unwrap();

        // Duplicate submit while executing must NOT start a second executor.
        sched.submit(r1.clone());
        tokio::task::yield_now().await;
        assert_eq!(exec.exec_count("r1"), 1);

        // Resuming decision arrives BEFORE executor returns Suspended.
        let mut r1_resuming = r1;
        r1_resuming.status = RunStatus::Resuming;
        sched.submit(r1_resuming);
        tokio::task::yield_now().await;
        assert_eq!(
            exec.exec_count("r1"),
            1,
            "must not run two executors at once"
        );

        // Now first execution returns Suspended -> must immediately execute a second time.
        rel1.send(RunExit::Suspended).unwrap();
        let _ = st2.await.unwrap();
        assert_eq!(exec.exec_count("r1"), 2);

        rel2.send(RunExit::Finished).unwrap();
        sched.shutdown(Duration::from_secs(1)).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancel_waiting_executing_unknown_finished_and_resume_race() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.per_context = vec![PerContextLimit {
            key: ContextKey("p.k".into()),
            running: 1,
            queued: 10,
        }];
        let sched = FairScheduler::new(&limits);
        let exec = ScriptedExecutor::new();
        sched.start(exec.clone());

        // 1. Cancel unknown run is a no-op.
        sched.cancel(&RunId("unknown".into()));

        // 2. Cancel queued run in a session behind an executing run.
        let (st1, rel1) = exec.block("r1");
        sched.submit(make_run("r1", 1, "s1", RunStatus::Queued));
        sched.submit(make_run("r2_queued", 2, "s1", RunStatus::Queued));
        sched.submit(make_run("r3_after", 3, "s1", RunStatus::Queued));
        let tok1 = st1.await.unwrap();

        sched.cancel(&RunId("r2_queued".into()));

        // 3. Cancel executing run: fires token, keeps session until executor returns.
        sched.cancel(&RunId("r1".into()));
        assert!(tok1.is_cancelled());
        tokio::task::yield_now().await;
        assert_eq!(
            exec.exec_count("r3_after"),
            0,
            "executing run keeps session until exit"
        );

        let (st3, rel3) = exec.block("r3_after");
        rel1.send(RunExit::Finished).unwrap();
        let _ = st3.await.unwrap();
        assert_eq!(exec.exec_count("r2_queued"), 0);
        rel3.send(RunExit::Finished).unwrap();

        // 4. Cancel already-finished run is a no-op.
        wait_until(Duration::from_secs(2), "r3_after done", || {
            let exec = exec.clone();
            async move { (exec.active_total.load(Ordering::SeqCst) == 0).then_some(()) }
        })
        .await;
        sched.cancel(&RunId("r1".into()));

        // 5. Cancel suspended run frees its session so next queued run starts.
        sched.submit(make_run("susp1", 10, "s2", RunStatus::Suspended));
        let (st_after_susp, rel_after_susp) = exec.block("after_susp");
        sched.submit(make_run("after_susp", 11, "s2", RunStatus::Queued));
        tokio::task::yield_now().await;
        assert_eq!(exec.exec_count("after_susp"), 0);

        sched.cancel(&RunId("susp1".into()));
        let _ = st_after_susp.await.unwrap();
        rel_after_susp.send(RunExit::Finished).unwrap();

        // 6. Cancel waiting resuming run (blocked by per_context) frees its session.
        let (st_hold, rel_hold) = exec.block("hold");
        sched.submit(with_ctx(
            make_run("hold", 20, "s3", RunStatus::Queued),
            &[("p.k", "v")],
        ));
        let _ = st_hold.await.unwrap();

        sched.submit(with_ctx(
            make_run("res_wait", 21, "s4", RunStatus::Resuming),
            &[("p.k", "v")],
        ));
        let (st_s4_next, rel_s4_next) = exec.block("s4_next");
        sched.submit(make_run("s4_next", 22, "s4", RunStatus::Queued));
        tokio::task::yield_now().await;
        assert_eq!(exec.exec_count("s4_next"), 0);

        sched.cancel(&RunId("res_wait".into()));
        let _ = st_s4_next.await.unwrap();
        assert_eq!(exec.exec_count("res_wait"), 0);
        rel_s4_next.send(RunExit::Finished).unwrap();
        rel_hold.send(RunExit::Finished).unwrap();

        // 7. Resuming decision raced with cancel while executing: run must NOT resume.
        let (st_race, rel_race) = exec.block("race");
        let race_run = make_run("race", 30, "s5", RunStatus::Queued);
        sched.submit(race_run.clone());
        let (st_s5_next, rel_s5_next) = exec.block("s5_next");
        sched.submit(make_run("s5_next", 31, "s5", RunStatus::Queued));
        let tok_race = st_race.await.unwrap();

        let mut race_resuming = race_run;
        race_resuming.status = RunStatus::Resuming;
        sched.submit(race_resuming);
        sched.cancel(&RunId("race".into()));
        assert!(tok_race.is_cancelled());

        rel_race.send(RunExit::Suspended).unwrap();
        let _ = st_s5_next.await.unwrap();
        assert_eq!(exec.exec_count("race"), 1, "cancelled run must not resume");
        rel_s5_next.send(RunExit::Finished).unwrap();

        sched.shutdown(Duration::from_secs(1)).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn executor_panic_frees_session_and_context_slots() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.per_context = vec![PerContextLimit {
            key: ContextKey("p.user".into()),
            running: 1,
            queued: 10,
        }];
        let sched = FairScheduler::new(&limits);
        let exec = ScriptedExecutor::new();
        exec.push_step("boom", Step::Panic("simulated executor panic"));
        let (st_same_sess, rel_same_sess) = exec.block("same_sess");
        let (st_same_ctx, rel_same_ctx) = exec.block("same_ctx");

        sched.start(exec.clone());
        sched.submit(with_ctx(
            make_run("boom", 1, "s1", RunStatus::Queued),
            &[("p.user", "u1")],
        ));
        sched.submit(make_run("same_sess", 2, "s1", RunStatus::Queued));
        sched.submit(with_ctx(
            make_run("same_ctx", 3, "s2", RunStatus::Queued),
            &[("p.user", "u1")],
        ));

        let _ = st_same_sess.await.unwrap();
        let _ = st_same_ctx.await.unwrap();

        rel_same_sess.send(RunExit::Finished).unwrap();
        rel_same_ctx.send(RunExit::Finished).unwrap();
        sched.shutdown(Duration::from_secs(1)).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shutdown_waits_for_grace_starts_nothing_more_and_aborts_stragglers() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        // Case 1: executing run finishes within grace; queued run does NOT start.
        {
            let sched = FairScheduler::new(&default_limits());
            let exec = ScriptedExecutor::new();
            let (st1, rel1) = exec.block("r1");
            sched.start(exec.clone());
            sched.submit(make_run("r1", 1, "s1", RunStatus::Queued));
            sched.submit(make_run("r2", 2, "s1", RunStatus::Queued));
            let tok1 = st1.await.unwrap();

            let sched_c = sched.clone();
            let shutdown_task = tokio::spawn(async move {
                sched_c.shutdown(Duration::from_secs(5)).await;
            });
            tokio::task::yield_now().await;
            assert!(!tok1.is_cancelled(), "shutdown must not cancel token");

            rel1.send(RunExit::Finished).unwrap();
            shutdown_task.await.unwrap();
            assert_eq!(exec.exec_count("r2"), 0, "shutdown must start nothing more");
        }

        // Case 2: straggler exceeds grace and is aborted (using paused time!).
        {
            tokio::time::pause();
            let sched = FairScheduler::new(&default_limits());
            let dropped = Arc::new(AtomicBool::new(false));

            struct HangingExec {
                started: Arc<Notify>,
                dropped: Arc<AtomicBool>,
            }
            #[async_trait]
            impl RunExecutor for HangingExec {
                async fn execute(&self, _run: Run, _cancel: CancellationToken) -> RunExit {
                    struct DropFlag(Arc<AtomicBool>);
                    impl Drop for DropFlag {
                        fn drop(&mut self) {
                            self.0.store(true, Ordering::SeqCst);
                        }
                    }
                    let _flag = DropFlag(self.dropped.clone());
                    self.started.notify_one();
                    std::future::pending::<RunExit>().await
                }
            }

            let started = Arc::new(Notify::new());
            sched.start(Arc::new(HangingExec {
                started: started.clone(),
                dropped: dropped.clone(),
            }));
            sched.submit(make_run("hang", 1, "s1", RunStatus::Queued));
            started.notified().await;

            sched.shutdown(Duration::from_millis(200)).await;
            assert!(dropped.load(Ordering::SeqCst), "straggler must be aborted");
            tokio::time::resume();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn llm_slot_panic_releases_permit() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.llm_concurrency = 1;
        let sched = FairScheduler::new(&limits);

        let s = sched.clone();
        let handle = tokio::spawn(async move {
            let _permit = s.llm_slot("a", &sess("s1")).await;
            panic!("boom while holding llm permit");
        });
        assert!(handle.await.unwrap_err().is_panic());

        // Slot must be free now.
        let p = sched.llm_slot("a", &sess("s2")).await;
        drop(p);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn llm_slots_random_stress_reserves_and_dropped_waiters() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.llm_concurrency = 5;
        limits.llm_reserve.insert("incident".into(), 2); // 2 reserved for incident, 3 shared
        let sched = FairScheduler::new(&limits);

        let total_active = Arc::new(AtomicUsize::new(0));
        let non_inc_active = Arc::new(AtomicUsize::new(0));
        let max_total = Arc::new(AtomicUsize::new(0));
        let max_non_inc = Arc::new(AtomicUsize::new(0));

        // 1. Verify incident reserve is always available even when 3 non-incident hold all shared slots.
        let mut shared_permits = Vec::new();
        for i in 0..3 {
            shared_permits.push(sched.llm_slot("discord", &sess(&format!("d{i}"))).await);
        }
        // incident MUST still get its 2 reserved slots immediately!
        let inc1 = sched.llm_slot("incident", &sess("inc1")).await;
        let inc2 = sched.llm_slot("incident", &sess("inc2")).await;
        drop(inc1);
        drop(inc2);
        drop(shared_permits);

        // 2. Random concurrent acquire, release, and dropped waiters.
        let mut handles = Vec::new();
        for worker in 0..40usize {
            let sched = sched.clone();
            let total_active = total_active.clone();
            let non_inc_active = non_inc_active.clone();
            let max_total = max_total.clone();
            let max_non_inc = max_non_inc.clone();

            handles.push(tokio::spawn(async move {
                let mut state = (worker as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let mut next_rand = || {
                    state ^= state >> 12;
                    state ^= state << 25;
                    state ^= state >> 27;
                    state.wrapping_mul(0x2545_f491_4f6c_dd1d)
                };

                let agent = if worker % 4 == 0 {
                    "incident"
                } else {
                    "discord"
                };
                let session = sess(&format!("w{worker}"));

                for _ in 0..25 {
                    let should_cancel = next_rand() % 4 == 0;
                    if should_cancel {
                        // Start acquiring, then drop on yield to exercise waiter removal & handoff race.
                        tokio::select! {
                            permit = sched.llm_slot(agent, &session) => {
                                drop(permit);
                            }
                            () = tokio::task::yield_now() => {}
                        }
                    } else {
                        let permit = sched.llm_slot(agent, &session).await;
                        let cur_total = total_active.fetch_add(1, Ordering::SeqCst) + 1;
                        max_total.fetch_max(cur_total, Ordering::SeqCst);
                        assert!(cur_total <= 5, "llm_concurrency exceeded: {cur_total} > 5");
                        if agent != "incident" {
                            let cur_non = non_inc_active.fetch_add(1, Ordering::SeqCst) + 1;
                            max_non_inc.fetch_max(cur_non, Ordering::SeqCst);
                            assert!(
                                cur_non <= 3,
                                "non-reserved agents exceeded shared capacity: {cur_non} > 3"
                            );
                        }
                        tokio::task::yield_now().await;
                        if agent != "incident" {
                            non_inc_active.fetch_sub(1, Ordering::SeqCst);
                        }
                        total_active.fetch_sub(1, Ordering::SeqCst);
                        drop(permit);
                    }
                }
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        // 3. Verify NO slots were lost: we can acquire all 3 shared + 2 reserved simultaneously.
        let mut all = Vec::new();
        for i in 0..3 {
            all.push(sched.llm_slot("discord", &sess(&format!("end_d{i}"))).await);
        }
        for i in 0..2 {
            all.push(
                sched
                    .llm_slot("incident", &sess(&format!("end_i{i}")))
                    .await,
            );
        }
        drop(all);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn llm_slot_reserve_priority_skip_and_dropped_waiter_handoff() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.llm_concurrency = 2;
        limits.llm_reserve.insert("incident".into(), 1); // 1 reserved, 1 shared
        let sched = FairScheduler::new(&limits);

        // incident takes reserved first, then shared.
        let p_res = sched.llm_slot("incident", &sess("i1")).await;
        let p_shared = sched.llm_slot("incident", &sess("i2")).await;

        // Waiter 1 (discord) cannot use incident's reserve; waiter 2 (incident) can.
        let s1 = sched.clone();
        let discord_waiter = tokio::spawn(async move { s1.llm_slot("discord", &sess("d1")).await });
        tokio::task::yield_now().await;

        let s2 = sched.clone();
        let incident_waiter =
            tokio::spawn(async move { s2.llm_slot("incident", &sess("i3")).await });
        tokio::task::yield_now().await;

        drop(p_res);
        let p_inc3 = incident_waiter.await.unwrap();
        assert!(!discord_waiter.is_finished());

        // Add another discord waiter behind discord_waiter, then drop discord_waiter on handoff.
        drop(p_shared);
        let p_d1 = discord_waiter.await.unwrap();

        // Test dropped waiter handoff via FairScheduler::llm_slot.
        let s_d2 = sess("d2");
        let s_d3 = sess("d3");
        let mut fut1 = Box::pin(sched.llm_slot("discord", &s_d2));
        let mut fut2 = Box::pin(sched.llm_slot("discord", &s_d3));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(fut1.as_mut().poll(&mut cx).is_pending());
        assert!(fut2.as_mut().poll(&mut cx).is_pending());

        drop(p_d1);
        drop(fut1);
        let p_d3 = fut2.await;

        drop(p_inc3);
        drop(p_d3);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn llm_slots_fairness_greedy_session_cannot_starve_others() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.llm_concurrency = 1;
        let sched = FairScheduler::new(&limits);

        let stop = Arc::new(AtomicBool::new(false));
        let total_grants = Arc::new(AtomicUsize::new(0));
        let start_loop = Arc::new(Notify::new());
        let first_acquired = Arc::new(Notify::new());

        // Greedy session asking in a tight loop (no yield inside the loop).
        let greedy_task = {
            let sched = sched.clone();
            let stop = stop.clone();
            let total_grants = total_grants.clone();
            let start_loop = start_loop.clone();
            let first_acquired = first_acquired.clone();
            tokio::spawn(async move {
                let g = sess("greedy");
                let permit = sched.llm_slot("a", &g).await;
                first_acquired.notify_one();
                start_loop.notified().await;
                drop(permit);

                while !stop.load(Ordering::Relaxed) {
                    let permit = sched.llm_slot("a", &g).await;
                    total_grants.fetch_add(1, Ordering::SeqCst);
                    drop(permit);
                }
            })
        };

        first_acquired.notified().await;

        // Spawn 20 other sessions while greedy holds the slot so they contend directly.
        // Fairness is between waiters, so all of them must be queued before greedy loops.
        let queued = Arc::new(Barrier::new(21));
        let mut others = Vec::new();
        for i in 0..20usize {
            let sched = sched.clone();
            let total_grants = total_grants.clone();
            let queued = queued.clone();
            others.push(tokio::spawn(async move {
                let session = sess(&format!("other_{i}"));
                let mut slot = sched.llm_slot("a", &session);
                let first = poll_fn(|cx| Poll::Ready(slot.as_mut().poll(cx))).await;
                assert!(first.is_pending(), "greedy still holds the only slot");
                queued.wait().await;
                let permit = slot.await;
                let grant_no = total_grants.fetch_add(1, Ordering::SeqCst) + 1;
                drop(permit);
                grant_no
            }));
        }

        queued.wait().await;
        // Release greedy into its tight loop.
        start_loop.notify_one();

        let mut max_grant_no = 0usize;
        for h in others {
            let g = h.await.unwrap();
            max_grant_no = max_grant_no.max(g);
        }

        stop.store(true, Ordering::SeqCst);
        greedy_task.await.unwrap();

        // With 20 others and round-robin handoff, all 20 must be served within a bounded number of grants.
        assert!(
            max_grant_no <= 60,
            "greedy session starved others: took {max_grant_no} grants to serve 20 sessions"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tool_slot_per_server_limit_and_unlimited_when_absent() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut limits = default_limits();
        limits.tool_concurrency.insert("music".into(), 2);
        let sched = FairScheduler::new(&limits);

        // Limited server `music`: 2 concurrent, 3rd waits.
        let p1 = sched.tool_slot("music").await;
        let p2 = sched.tool_slot("music").await;

        let s = sched.clone();
        let waiter = tokio::spawn(async move { s.tool_slot("music").await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        // Unlimited server `k8s`: many concurrent permits succeed immediately.
        let mut k8s_permits = Vec::new();
        for _ in 0..20 {
            k8s_permits.push(sched.tool_slot("k8s").await);
        }

        // Release one `music` permit -> waiter proceeds.
        drop(p1);
        let p3 = waiter.await.unwrap();
        drop(p2);
        drop(p3);
        drop(k8s_permits);

        // Panic while holding tool permit frees it.
        let s = sched.clone();
        let panic_task = tokio::spawn(async move {
            let _p = s.tool_slot("music").await;
            panic!("boom while holding tool permit");
        });
        assert!(panic_task.await.unwrap_err().is_panic());

        let a = sched.tool_slot("music").await;
        let b = sched.tool_slot("music").await;
        drop(a);
        drop(b);
    })
    .await
    .unwrap();
}
