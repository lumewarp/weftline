//! Pure run-scheduling state machine.
//!
//! Takes events (`submit`, `cancel`, `exited`, `start`, `begin_shutdown`) and
//! returns which runs to start or cancel. Holds no tasks, timers, or I/O, so
//! every rule and race can be tested deterministically.

use std::collections::{BTreeSet, HashMap};

use tokio_util::sync::CancellationToken;

use crate::ports::RunExit;
use crate::settings::PerContextLimit;
use crate::types::{ContextValue, Run, RunId, RunStatus, SessionKey};

/// A run that the driver should spawn now.
#[derive(Debug)]
pub(crate) struct StartRun {
    pub(crate) run: Run,
    pub(crate) cancel: CancellationToken,
}

#[derive(Debug)]
enum EntryState {
    /// Waiting in its session's `queued` set; does not hold the session yet.
    Queued,
    /// Holds its session; waiting for `submit(Resuming)` or `cancel`.
    Suspended,
    /// Holds its session (`Cancelling`, `Running` after restart, or `Resuming`);
    /// waiting for `per_context` room. Scheduled before `Queued`.
    WaitingPriority,
    /// Currently executing in a `RunExecutor`. Holds its session and `per_context` slots.
    Executing {
        cancel: CancellationToken,
        cancel_requested: bool,
        pending_resume: Option<Run>,
    },
}

#[derive(Debug)]
struct RunEntry {
    run: Run,
    state: EntryState,
}

#[derive(Debug, Default)]
struct SessionState {
    /// Run currently holding the session (`Executing`, `Suspended`, or `WaitingPriority`).
    holder: Option<RunId>,
    /// `Queued` runs for this session, ordered strictly by `(seq, id)`.
    queued: BTreeSet<(i64, RunId)>,
    /// Mirror of this session's current entry in `RunCore::ready_queued`, if any.
    ready_head: Option<(i64, RunId)>,
}

/// Pure scheduling core.
#[derive(Debug)]
pub(crate) struct RunCore {
    per_context: Vec<PerContextLimit>,
    /// Indexed by `per_context` position -> context value -> executing count.
    context_in_use: Vec<HashMap<ContextValue, usize>>,
    started: bool,
    shutting_down: bool,
    runs: HashMap<RunId, RunEntry>,
    sessions: HashMap<SessionKey, SessionState>,
    /// All runs currently in `EntryState::WaitingPriority`, ordered by `(seq, id)`.
    ready_priority: BTreeSet<(i64, RunId)>,
    /// The head `Queued` run of each session with `holder.is_none()`, ordered by `(seq, id)`.
    ready_queued: BTreeSet<(i64, RunId)>,
}

impl RunCore {
    pub(crate) fn new(per_context: Vec<PerContextLimit>) -> Self {
        let context_in_use = vec![HashMap::new(); per_context.len()];
        Self {
            per_context,
            context_in_use,
            started: false,
            shutting_down: false,
            runs: HashMap::new(),
            sessions: HashMap::new(),
            ready_priority: BTreeSet::new(),
            ready_queued: BTreeSet::new(),
        }
    }

    pub(crate) fn start(&mut self) -> Vec<StartRun> {
        if self.started || self.shutting_down {
            return Vec::new();
        }
        self.started = true;
        self.dispatch()
    }

    pub(crate) fn begin_shutdown(&mut self) {
        self.shutting_down = true;
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutting_down
    }

    pub(crate) fn submit(&mut self, run: Run) -> Vec<StartRun> {
        if run.status.is_terminal() {
            return Vec::new();
        }

        if self.runs.contains_key(&run.id) {
            self.update_existing(run);
        } else {
            self.insert_new(run);
        }

        self.dispatch()
    }

    /// Returns a `CancellationToken` to cancel if the run is currently executing.
    /// Also returns any runs that can now start because a waiting run freed its session.
    pub(crate) fn cancel(&mut self, run_id: &RunId) -> (Option<CancellationToken>, Vec<StartRun>) {
        let Some(entry) = self.runs.get_mut(run_id) else {
            return (None, Vec::new());
        };

        if let EntryState::Executing {
            cancel,
            cancel_requested,
            pending_resume,
        } = &mut entry.state
        {
            *cancel_requested = true;
            *pending_resume = None;
            return (Some(cancel.clone()), Vec::new());
        }

        // Waiting run (`Queued`, `Suspended`, or `WaitingPriority`): drop it and free session if held.
        let entry = self.runs.remove(run_id).expect("checked present");
        let key = (entry.run.seq, entry.run.id.clone());
        let session_key = entry.run.session.clone();

        match entry.state {
            EntryState::Queued => {
                if let Some(session) = self.sessions.get_mut(&session_key) {
                    session.queued.remove(&key);
                }
            }
            EntryState::Suspended => {
                if let Some(session) = self.sessions.get_mut(&session_key)
                    && session.holder.as_ref() == Some(run_id)
                {
                    session.holder = None;
                }
            }
            EntryState::WaitingPriority => {
                self.ready_priority.remove(&key);
                if let Some(session) = self.sessions.get_mut(&session_key)
                    && session.holder.as_ref() == Some(run_id)
                {
                    session.holder = None;
                }
            }
            EntryState::Executing { .. } => unreachable!("handled above"),
        }

        self.sync_or_prune_session(&session_key);
        (None, self.dispatch())
    }

    pub(crate) fn exited(&mut self, run_id: &RunId, exit: RunExit) -> Vec<StartRun> {
        let Some(entry) = self.runs.get(run_id) else {
            return Vec::new();
        };
        if !matches!(entry.state, EntryState::Executing { .. }) {
            return Vec::new();
        }

        // Release `per_context` slots held while executing.
        let run_for_release = entry.run.clone();
        self.release_context(&run_for_release);

        let entry = self.runs.get_mut(run_id).expect("checked present");
        let (cancel_requested, pending_resume) = match &mut entry.state {
            EntryState::Executing {
                cancel_requested,
                pending_resume,
                ..
            } => (*cancel_requested, pending_resume.take()),
            _ => unreachable!("checked Executing"),
        };

        if exit == RunExit::Suspended && !cancel_requested {
            if let Some(resumed_run) = pending_resume {
                let key = (resumed_run.seq, resumed_run.id.clone());
                entry.run = resumed_run;
                entry.state = EntryState::WaitingPriority;
                self.ready_priority.insert(key);
            } else {
                entry.run.status = RunStatus::Suspended;
                entry.state = EntryState::Suspended;
            }
        } else {
            // Finished or cancelled while executing: remove run and release session.
            let removed = self.runs.remove(run_id).expect("checked present");
            let session_key = removed.run.session;
            if let Some(session) = self.sessions.get_mut(&session_key)
                && session.holder.as_ref() == Some(run_id)
            {
                session.holder = None;
            }
            self.sync_or_prune_session(&session_key);
        }

        self.dispatch()
    }

    fn insert_new(&mut self, run: Run) {
        let run_id = run.id.clone();
        let seq = run.seq;
        let session_key = run.session.clone();
        let status = run.status;

        match status {
            RunStatus::Queued => {
                self.runs.insert(
                    run_id.clone(),
                    RunEntry {
                        run,
                        state: EntryState::Queued,
                    },
                );
                let session = self.sessions.entry(session_key.clone()).or_default();
                session.queued.insert((seq, run_id));
                self.sync_or_prune_session(&session_key);
            }
            RunStatus::Suspended => {
                self.runs.insert(
                    run_id.clone(),
                    RunEntry {
                        run,
                        state: EntryState::Suspended,
                    },
                );
                let session = self.sessions.entry(session_key.clone()).or_default();
                debug_assert!(session.holder.is_none(), "session already has a holder");
                session.holder = Some(run_id);
                self.sync_or_prune_session(&session_key);
            }
            RunStatus::Running | RunStatus::Resuming | RunStatus::Cancelling => {
                self.runs.insert(
                    run_id.clone(),
                    RunEntry {
                        run,
                        state: EntryState::WaitingPriority,
                    },
                );
                let session = self.sessions.entry(session_key.clone()).or_default();
                debug_assert!(session.holder.is_none(), "session already has a holder");
                session.holder = Some(run_id.clone());
                self.ready_priority.insert((seq, run_id));
                self.sync_or_prune_session(&session_key);
            }
            RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled => {}
        }
    }

    fn update_existing(&mut self, run: Run) {
        let run_id = run.id.clone();
        let new_status = run.status;
        let session_key = run.session.clone();

        let Some(entry) = self.runs.get_mut(&run_id) else {
            return;
        };

        match &mut entry.state {
            EntryState::Executing {
                cancel_requested,
                pending_resume,
                ..
            } => {
                if new_status == RunStatus::Resuming && !*cancel_requested {
                    *pending_resume = Some(run);
                }
            }
            EntryState::Suspended => match new_status {
                RunStatus::Resuming | RunStatus::Running | RunStatus::Cancelling => {
                    let key = (run.seq, run.id.clone());
                    entry.run = run;
                    entry.state = EntryState::WaitingPriority;
                    self.ready_priority.insert(key);
                }
                _ => {}
            },
            EntryState::WaitingPriority => {
                if matches!(
                    new_status,
                    RunStatus::Resuming | RunStatus::Running | RunStatus::Cancelling
                ) {
                    let old_key = (entry.run.seq, entry.run.id.clone());
                    let new_key = (run.seq, run.id.clone());
                    if old_key != new_key {
                        self.ready_priority.remove(&old_key);
                        self.ready_priority.insert(new_key);
                    }
                    entry.run = run;
                }
            }
            EntryState::Queued => {
                if new_status == RunStatus::Queued {
                    return;
                }
                let old_key = (entry.run.seq, entry.run.id.clone());
                let can_claim = self
                    .sessions
                    .get(&session_key)
                    .is_some_and(|s| s.holder.is_none());
                if !can_claim {
                    return;
                }
                match new_status {
                    RunStatus::Suspended => {
                        entry.run = run;
                        entry.state = EntryState::Suspended;
                        if let Some(session) = self.sessions.get_mut(&session_key) {
                            session.queued.remove(&old_key);
                            session.holder = Some(run_id);
                        }
                        self.sync_or_prune_session(&session_key);
                    }
                    RunStatus::Running | RunStatus::Resuming | RunStatus::Cancelling => {
                        let new_key = (run.seq, run.id.clone());
                        entry.run = run;
                        entry.state = EntryState::WaitingPriority;
                        if let Some(session) = self.sessions.get_mut(&session_key) {
                            session.queued.remove(&old_key);
                            session.holder = Some(run_id);
                        }
                        self.ready_priority.insert(new_key);
                        self.sync_or_prune_session(&session_key);
                    }
                    _ => {}
                }
            }
        }
    }

    fn sync_or_prune_session(&mut self, session_key: &SessionKey) {
        let Some(session) = self.sessions.get_mut(session_key) else {
            return;
        };

        let desired_head = if session.holder.is_none() {
            session.queued.first().cloned()
        } else {
            None
        };

        if session.ready_head != desired_head {
            if let Some(old) = session.ready_head.take() {
                self.ready_queued.remove(&old);
            }
            if let Some(new) = desired_head {
                self.ready_queued.insert(new.clone());
                session.ready_head = Some(new);
            }
        }

        if session.holder.is_none() && session.queued.is_empty() {
            self.sessions.remove(session_key);
        }
    }

    fn dispatch(&mut self) -> Vec<StartRun> {
        if !self.started || self.shutting_down {
            return Vec::new();
        }

        let mut starts = Vec::new();

        // Group 0: Cancelling, Running (after restart), Resuming — ordered by `(seq, id)`.
        let priority_candidates: Vec<(i64, RunId)> = self.ready_priority.iter().cloned().collect();
        for key in priority_candidates {
            let Some(entry) = self.runs.get(&key.1) else {
                self.ready_priority.remove(&key);
                continue;
            };
            if !self.has_context_room(&entry.run) {
                continue;
            }
            self.ready_priority.remove(&key);
            let run = entry.run.clone();
            self.claim_context(&run);
            let cancel = CancellationToken::new();
            let entry = self.runs.get_mut(&key.1).expect("checked present");
            entry.state = EntryState::Executing {
                cancel: cancel.clone(),
                cancel_requested: false,
                pending_resume: None,
            };
            starts.push(StartRun { run, cancel });
        }

        // Group 1: Queued — ordered by `(seq, id)`, skipping runs blocked on `per_context`.
        let queued_candidates: Vec<(i64, RunId)> = self.ready_queued.iter().cloned().collect();
        for key in queued_candidates {
            let Some(entry) = self.runs.get(&key.1) else {
                self.ready_queued.remove(&key);
                continue;
            };
            if !self.has_context_room(&entry.run) {
                continue;
            }
            let run = entry.run.clone();
            let session_key = run.session.clone();
            self.claim_context(&run);

            if let Some(session) = self.sessions.get_mut(&session_key) {
                session.queued.remove(&key);
                session.holder = Some(key.1.clone());
            }
            self.sync_or_prune_session(&session_key);

            let cancel = CancellationToken::new();
            let entry = self.runs.get_mut(&key.1).expect("checked present");
            entry.state = EntryState::Executing {
                cancel: cancel.clone(),
                cancel_requested: false,
                pending_resume: None,
            };
            starts.push(StartRun { run, cancel });
        }

        starts
    }

    fn has_context_room(&self, run: &Run) -> bool {
        for (idx, limit) in self.per_context.iter().enumerate() {
            if let Some(val) = run.context.get(&limit.key) {
                let current = self.context_in_use[idx].get(val).copied().unwrap_or(0);
                if current >= limit.running {
                    return false;
                }
            }
        }
        true
    }

    fn claim_context(&mut self, run: &Run) {
        for (idx, limit) in self.per_context.iter().enumerate() {
            if let Some(val) = run.context.get(&limit.key) {
                *self.context_in_use[idx].entry(val.clone()).or_insert(0) += 1;
            }
        }
    }

    fn release_context(&mut self, run: &Run) {
        for (idx, limit) in self.per_context.iter().enumerate() {
            if let Some(val) = run.context.get(&limit.key)
                && let Some(count) = self.context_in_use[idx].get_mut(val)
            {
                *count -= 1;
                if *count == 0 {
                    self.context_in_use[idx].remove(val);
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.runs.is_empty()
            && self.sessions.is_empty()
            && self.ready_priority.is_empty()
            && self.ready_queued.is_empty()
            && self.context_in_use.iter().all(HashMap::is_empty)
    }

    #[cfg(test)]
    pub(crate) fn assert_invariants(&self) {
        // 1. Recompute per_context usage from Executing runs and verify limits.
        let mut expected_ctx: Vec<HashMap<ContextValue, usize>> =
            vec![HashMap::new(); self.per_context.len()];
        let mut executing_per_session: HashMap<SessionKey, usize> = HashMap::new();

        for (id, entry) in &self.runs {
            assert_eq!(id, &entry.run.id);
            if matches!(entry.state, EntryState::Executing { .. }) {
                *executing_per_session
                    .entry(entry.run.session.clone())
                    .or_insert(0) += 1;
                for (idx, limit) in self.per_context.iter().enumerate() {
                    if let Some(val) = entry.run.context.get(&limit.key) {
                        *expected_ctx[idx].entry(val.clone()).or_insert(0) += 1;
                    }
                }
            }
        }

        // At most one executing run per session.
        for (session, count) in &executing_per_session {
            assert!(*count <= 1, "session {session} has {count} executing runs");
        }

        // per_context counts match and never exceed limit.running.
        assert_eq!(self.context_in_use, expected_ctx);
        for (idx, limit) in self.per_context.iter().enumerate() {
            for (val, &count) in &self.context_in_use[idx] {
                assert!(count > 0, "stale zero entry in context_in_use");
                assert!(
                    count <= limit.running,
                    "per_context {}={:?} exceeded: {} > {}",
                    limit.key,
                    val,
                    count,
                    limit.running
                );
            }
        }

        // 2. Every session in `sessions` is non-empty and its holder/queued are consistent.
        for (session_key, session) in &self.sessions {
            assert!(
                session.holder.is_some() || !session.queued.is_empty(),
                "empty session {session_key} was not pruned"
            );
            if let Some(holder_id) = &session.holder {
                let entry = self
                    .runs
                    .get(holder_id)
                    .expect("session holder must exist in runs");
                assert!(!matches!(entry.state, EntryState::Queued));
                assert!(session.ready_head.is_none());
            } else {
                assert_eq!(session.ready_head, session.queued.first().cloned());
            }
            for (seq, run_id) in &session.queued {
                let entry = self
                    .runs
                    .get(run_id)
                    .expect("queued run must exist in runs");
                assert!(matches!(entry.state, EntryState::Queued));
                assert_eq!(entry.run.seq, *seq);
            }
        }

        // 3. If started and not shutting down, nobody waits while it could run.
        if self.started && !self.shutting_down {
            for (_, run_id) in &self.ready_priority {
                let entry = self.runs.get(run_id).expect("ready_priority run exists");
                assert!(
                    !self.has_context_room(&entry.run),
                    "priority run {run_id} is waiting even though it has context room"
                );
            }
            for (_, run_id) in &self.ready_queued {
                let entry = self.runs.get(run_id).expect("ready_queued run exists");
                assert!(
                    !self.has_context_room(&entry.run),
                    "queued run {run_id} is waiting even though it has context room"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::types::{Context, ContextKey, InputPart};

    /// Small deterministic PRNG (xorshift64*) — no external dependency needed.
    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Self {
            Self(if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            })
        }

        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }

        fn gen_range(&mut self, upper: usize) -> usize {
            (self.next_u64() as usize) % upper
        }
    }

    fn make_run(id: &str, seq: i64, session: &str, status: RunStatus, ctx: Context) -> Run {
        Run {
            id: RunId(id.to_owned()),
            seq,
            agent: "a".to_owned(),
            session: SessionKey {
                plugin: "p".to_owned(),
                name: session.to_owned(),
            },
            input: vec![InputPart::Text {
                text: "hi".to_owned(),
            }],
            context: ctx,
            status,
        }
    }

    fn ctx_of(pairs: &[(&str, &str)]) -> Context {
        let mut map = BTreeMap::new();
        for (k, v) in pairs {
            map.insert(
                ContextKey((*k).to_owned()),
                ContextValue::Text((*v).to_owned()),
            );
        }
        map
    }

    #[test]
    fn duplicate_submit_does_not_execute_twice() {
        let mut core = RunCore::new(vec![]);
        core.start();
        let run = make_run("r1", 1, "s1", RunStatus::Queued, Context::new());
        let s1 = core.submit(run.clone());
        assert_eq!(s1.len(), 1);
        let s2 = core.submit(run);
        assert!(s2.is_empty());
        core.assert_invariants();
    }

    #[test]
    fn resume_race_before_suspended_exit() {
        let mut core = RunCore::new(vec![]);
        core.start();
        let r1 = make_run("r1", 1, "s1", RunStatus::Queued, Context::new());
        assert_eq!(core.submit(r1.clone()).len(), 1);

        // Decision arrives before executor returns Suspended.
        let mut r1_resuming = r1;
        r1_resuming.status = RunStatus::Resuming;
        assert!(core.submit(r1_resuming).is_empty());

        // Executor now returns Suspended -> immediately restarts once.
        let starts = core.exited(&RunId("r1".into()), RunExit::Suspended);
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].run.id, RunId("r1".into()));
        assert_eq!(starts[0].run.status, RunStatus::Resuming);

        // Finish cleans up everything.
        assert!(
            core.exited(&RunId("r1".into()), RunExit::Finished)
                .is_empty()
        );
        assert!(core.is_empty());
    }

    #[test]
    fn resume_raced_with_cancel_while_executing() {
        // Order A: submit(resuming) then cancel then Suspended exit -> must NOT restart.
        {
            let mut core = RunCore::new(vec![]);
            core.start();
            let r1 = make_run("r1", 1, "s1", RunStatus::Queued, Context::new());
            let r2 = make_run("r2", 2, "s1", RunStatus::Queued, Context::new());
            assert_eq!(core.submit(r1.clone()).len(), 1);
            assert!(core.submit(r2).is_empty());

            let mut resuming = r1;
            resuming.status = RunStatus::Resuming;
            assert!(core.submit(resuming).is_empty());

            let (tok, starts) = core.cancel(&RunId("r1".into()));
            assert!(tok.is_some());
            assert!(starts.is_empty());

            // Executor returns Suspended -> dropped, r2 starts!
            let starts = core.exited(&RunId("r1".into()), RunExit::Suspended);
            assert_eq!(starts.len(), 1);
            assert_eq!(starts[0].run.id, RunId("r2".into()));
        }

        // Order B: cancel then submit(resuming) then Suspended exit -> must NOT restart.
        {
            let mut core = RunCore::new(vec![]);
            core.start();
            let r1 = make_run("r1", 1, "s1", RunStatus::Queued, Context::new());
            let r2 = make_run("r2", 2, "s1", RunStatus::Queued, Context::new());
            assert_eq!(core.submit(r1.clone()).len(), 1);
            assert!(core.submit(r2).is_empty());

            let (tok, _) = core.cancel(&RunId("r1".into()));
            assert!(tok.is_some());

            let mut resuming = r1;
            resuming.status = RunStatus::Resuming;
            assert!(core.submit(resuming).is_empty());

            let starts = core.exited(&RunId("r1".into()), RunExit::Suspended);
            assert_eq!(starts.len(), 1);
            assert_eq!(starts[0].run.id, RunId("r2".into()));
        }
    }

    #[test]
    fn priority_group_beats_queued_and_orders_by_seq() {
        let limits = vec![PerContextLimit {
            key: ContextKey("p.user".into()),
            running: 1,
            queued: 10,
        }];
        let mut core = RunCore::new(limits);
        // Submit before start: queued with lower seq, resuming/running/cancelling with higher seqs.
        core.submit(make_run(
            "q1",
            1,
            "s1",
            RunStatus::Queued,
            ctx_of(&[("p.user", "u1")]),
        ));
        core.submit(make_run(
            "res",
            5,
            "s2",
            RunStatus::Resuming,
            ctx_of(&[("p.user", "u1")]),
        ));
        core.submit(make_run(
            "run",
            3,
            "s3",
            RunStatus::Running,
            ctx_of(&[("p.user", "u1")]),
        ));
        core.submit(make_run(
            "can",
            4,
            "s4",
            RunStatus::Cancelling,
            ctx_of(&[("p.user", "u1")]),
        ));

        let mut order = Vec::new();
        let mut started = core.start();
        while let Some(s) = started.pop() {
            order.push(s.run.id.0.clone());
            started = core.exited(&s.run.id, RunExit::Finished);
        }
        assert_eq!(order, vec!["run", "can", "res", "q1"]);
        assert!(core.is_empty());
    }

    /// Model test: 2500 seeded random histories checking every invariant at every step.
    #[test]
    fn model_test_random_histories() {
        let limits = vec![
            PerContextLimit {
                key: ContextKey("p.user".into()),
                running: 2,
                queued: 50,
            },
            PerContextLimit {
                key: ContextKey("p.guild".into()),
                running: 3,
                queued: 50,
            },
        ];

        for seed in 1_u64..=2500 {
            let result = std::panic::catch_unwind(|| run_one_history(seed, &limits));
            if let Err(payload) = result {
                eprintln!("model test failed for seed={seed}");
                std::panic::resume_unwind(payload);
            }
        }
    }

    fn run_one_history(seed: u64, limits: &[PerContextLimit]) {
        let mut rng = Rng::new(seed);
        let mut core = RunCore::new(limits.to_vec());

        // Decide whether to submit a few runs before start().
        let pre_start = rng.gen_range(4);
        let mut next_seq: i64 = 1;
        let mut executing: Vec<(RunId, Run)> = Vec::new();
        let mut suspended: Vec<(RunId, Run)> = Vec::new();
        let mut all_known: Vec<(RunId, Run)> = Vec::new();
        // Track highest seq ever started per session to verify strict seq order.
        let mut last_started_seq: HashMap<SessionKey, i64> = HashMap::new();
        // Track whether a run has already been started at least once (for resume seq check).
        let mut ever_started: HashMap<RunId, i64> = HashMap::new();

        let make_random_run = |rng: &mut Rng, next_seq: &mut i64, status: RunStatus| -> Run {
            let seq = *next_seq;
            *next_seq += 1;
            let session_idx = rng.gen_range(5);
            let agent_idx = rng.gen_range(3);
            let mut ctx = Context::new();
            // Sometimes omit a key so unlimited runs are also tested.
            if rng.gen_range(5) != 0 {
                let u = rng.gen_range(3);
                ctx.insert(
                    ContextKey("p.user".into()),
                    ContextValue::Text(format!("u{u}")),
                );
            }
            if rng.gen_range(5) != 0 {
                let g = rng.gen_range(2);
                ctx.insert(
                    ContextKey("p.guild".into()),
                    ContextValue::Text(format!("g{g}")),
                );
            }
            Run {
                id: RunId(format!("r{seq}")),
                seq,
                agent: format!("a{agent_idx}"),
                session: SessionKey {
                    plugin: "p".into(),
                    name: format!("s{session_idx}"),
                },
                input: vec![],
                context: ctx,
                status,
            }
        };

        let record_starts = |starts: Vec<StartRun>,
                             executing: &mut Vec<(RunId, Run)>,
                             suspended: &mut Vec<(RunId, Run)>,
                             last_started_seq: &mut HashMap<SessionKey, i64>,
                             ever_started: &mut HashMap<RunId, i64>| {
            for s in starts {
                assert!(
                    !executing.iter().any(|(id, _)| id == &s.run.id),
                    "double execution of {}",
                    s.run.id
                );
                suspended.retain(|(id, _)| id != &s.run.id);

                // Verify strict seq order per session for newly started runs.
                if let Some(&prev) = last_started_seq.get(&s.run.session) {
                    if ever_started.contains_key(&s.run.id) {
                        assert_eq!(
                            prev, s.run.seq,
                            "resumed run {} had seq {} != last {}",
                            s.run.id, s.run.seq, prev
                        );
                    } else {
                        assert!(
                            s.run.seq > prev,
                            "session {} started seq {} after {}",
                            s.run.session,
                            s.run.seq,
                            prev
                        );
                    }
                }
                last_started_seq.insert(s.run.session.clone(), s.run.seq);
                ever_started.insert(s.run.id.clone(), s.run.seq);
                executing.push((s.run.id.clone(), s.run));
            }
        };

        for _ in 0..pre_start {
            let run = make_random_run(&mut rng, &mut next_seq, RunStatus::Queued);
            all_known.push((run.id.clone(), run.clone()));
            let starts = core.submit(run);
            assert!(starts.is_empty(), "nothing may execute before start()");
            core.assert_invariants();
        }

        let starts = core.start();
        record_starts(
            starts,
            &mut executing,
            &mut suspended,
            &mut last_started_seq,
            &mut ever_started,
        );
        core.assert_invariants();

        let steps = 40 + rng.gen_range(40);
        for _ in 0..steps {
            let action = rng.gen_range(100);
            if action < 30 {
                // Submit a new queued run.
                let run = make_random_run(&mut rng, &mut next_seq, RunStatus::Queued);
                all_known.push((run.id.clone(), run.clone()));
                let starts = core.submit(run);
                record_starts(
                    starts,
                    &mut executing,
                    &mut suspended,
                    &mut last_started_seq,
                    &mut ever_started,
                );
            } else if action < 38 && !all_known.is_empty() {
                // Duplicate submit of an existing run (must not double-execute).
                let idx = rng.gen_range(all_known.len());
                let run = all_known[idx].1.clone();
                if core.runs.contains_key(&run.id) {
                    let starts = core.submit(run);
                    record_starts(
                        starts,
                        &mut executing,
                        &mut suspended,
                        &mut last_started_seq,
                        &mut ever_started,
                    );
                }
            } else if action < 52 && !executing.is_empty() {
                // Executing run finishes (or panics -> treated as Finished).
                let idx = rng.gen_range(executing.len());
                let (id, _) = executing.remove(idx);
                let starts = core.exited(&id, RunExit::Finished);
                record_starts(
                    starts,
                    &mut executing,
                    &mut suspended,
                    &mut last_started_seq,
                    &mut ever_started,
                );
            } else if action < 68 && !executing.is_empty() {
                // Executing run suspends.
                let idx = rng.gen_range(executing.len());
                let (id, run) = executing.remove(idx);
                let starts = core.exited(&id, RunExit::Suspended);
                if core
                    .runs
                    .get(&id)
                    .is_some_and(|e| matches!(e.state, EntryState::Suspended))
                {
                    suspended.push((id, run));
                }
                record_starts(
                    starts,
                    &mut executing,
                    &mut suspended,
                    &mut last_started_seq,
                    &mut ever_started,
                );
            } else if action < 80 && !suspended.is_empty() {
                // Resume a suspended run.
                let idx = rng.gen_range(suspended.len());
                let (_, mut run) = suspended.remove(idx);
                run.status = RunStatus::Resuming;
                let starts = core.submit(run);
                record_starts(
                    starts,
                    &mut executing,
                    &mut suspended,
                    &mut last_started_seq,
                    &mut ever_started,
                );
            } else if action < 88 && !executing.is_empty() {
                // Early resume race: submit(Resuming) while still executing!
                let idx = rng.gen_range(executing.len());
                let mut run = executing[idx].1.clone();
                run.status = RunStatus::Resuming;
                let starts = core.submit(run);
                assert!(
                    starts.is_empty(),
                    "must never double-execute on early resume"
                );
            } else if action < 98 && !all_known.is_empty() {
                // Cancel a random run (waiting, executing, or already finished).
                let idx = rng.gen_range(all_known.len());
                let id = all_known[idx].0.clone();
                let (_tok, starts) = core.cancel(&id);
                suspended.retain(|(sid, _)| sid != &id);
                record_starts(
                    starts,
                    &mut executing,
                    &mut suspended,
                    &mut last_started_seq,
                    &mut ever_started,
                );
            } else {
                // Cancel unknown run.
                let (tok, starts) = core.cancel(&RunId("unknown".into()));
                assert!(tok.is_none());
                assert!(starts.is_empty());
            }

            core.assert_invariants();
        }

        // Drain everything to completion: resume all suspended, finish all executing.
        loop {
            while let Some((_, mut run)) = suspended.pop() {
                run.status = RunStatus::Resuming;
                let starts = core.submit(run);
                record_starts(
                    starts,
                    &mut executing,
                    &mut suspended,
                    &mut last_started_seq,
                    &mut ever_started,
                );
                core.assert_invariants();
            }
            if let Some((id, _)) = executing.pop() {
                let starts = core.exited(&id, RunExit::Finished);
                record_starts(
                    starts,
                    &mut executing,
                    &mut suspended,
                    &mut last_started_seq,
                    &mut ever_started,
                );
                core.assert_invariants();
            } else {
                break;
            }
        }

        assert!(
            core.is_empty(),
            "internal maps not empty after draining all runs (seed={seed})"
        );
    }
}
