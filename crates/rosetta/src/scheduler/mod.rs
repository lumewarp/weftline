//! Implementation of [`crate::ports::Scheduler`].

mod core;
mod llm_slots;

use std::any::Any;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinHandle;

use crate::ports::{Permit, RunExecutor, RunExit, Scheduler};
use crate::settings::LimitSettings;
use crate::types::{Run, RunId, SessionKey};

use self::core::{RunCore, StartRun};
use self::llm_slots::LlmSlots;

struct SchedulerState {
    core: RunCore,
    executor: Option<Arc<dyn RunExecutor>>,
    runtime: Option<tokio::runtime::Handle>,
    tasks: HashMap<RunId, JoinHandle<()>>,
}

/// In-memory fair scheduler for runs, LLM slots, and tool server slots.
pub struct FairScheduler {
    state: Mutex<SchedulerState>,
    shutdown_notify: Notify,
    llm: Arc<LlmSlots>,
    tools: HashMap<String, Arc<Semaphore>>,
    self_weak: Weak<Self>,
}

impl std::fmt::Debug for FairScheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FairScheduler").finish_non_exhaustive()
    }
}

impl FairScheduler {
    pub fn new(limits: &LimitSettings) -> Arc<Self> {
        let llm = LlmSlots::new(limits.llm_concurrency, &limits.llm_reserve);
        let tools = limits
            .tool_concurrency
            .iter()
            .map(|(server, &cap)| (server.clone(), Arc::new(Semaphore::new(cap))))
            .collect();

        Arc::new_cyclic(|weak| Self {
            state: Mutex::new(SchedulerState {
                core: RunCore::new(limits.per_context.clone()),
                executor: None,
                runtime: None,
                tasks: HashMap::new(),
            }),
            shutdown_notify: Notify::new(),
            llm,
            tools,
            self_weak: weak.clone(),
        })
    }

    /// Nothing executes before this. Runs may be submitted earlier.
    pub fn start(&self, executor: Arc<dyn RunExecutor>) {
        let runtime = tokio::runtime::Handle::current();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.executor.is_some() || state.core.is_shutting_down() {
            return;
        }
        state.executor = Some(executor);
        state.runtime = Some(runtime);
        let starts = state.core.start();
        self.spawn_starts(&mut state, starts);
    }

    /// Starts nothing more, gives executing runs `grace` to end by themselves,
    /// then aborts them. Safe: the store can resume them.
    pub async fn shutdown(&self, grace: Duration) {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.core.begin_shutdown();
            // The executor holds this scheduler; let go so both can be dropped.
            state.executor = None;
            if state.tasks.is_empty() {
                return;
            }
        }

        let wait_all = async {
            loop {
                let notified = self.shutdown_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.tasks.is_empty() {
                        return;
                    }
                }
                notified.await;
            }
        };

        if tokio::time::timeout(grace, wait_all).await.is_err() {
            let remaining: Vec<(RunId, JoinHandle<()>)> = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                state.tasks.drain().collect()
            };
            for (_, handle) in &remaining {
                handle.abort();
            }
            for (run_id, handle) in remaining {
                let _ = handle.await;
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                let _ = state.core.exited(&run_id, RunExit::Finished);
            }
        }
    }

    fn spawn_starts(&self, state: &mut SchedulerState, starts: Vec<StartRun>) {
        if starts.is_empty() {
            return;
        }
        let Some(executor) = state.executor.clone() else {
            return;
        };
        let Some(runtime) = state.runtime.clone() else {
            return;
        };
        let Some(scheduler) = self.self_weak.upgrade() else {
            return;
        };

        for StartRun { run, cancel } in starts {
            let run_id = run.id.clone();
            let exec = Arc::clone(&executor);
            let sched = Arc::clone(&scheduler);
            let task_run_id = run_id.clone();

            let handle = runtime.spawn(async move {
                let result = AssertUnwindSafe(exec.execute(run, cancel))
                    .catch_unwind()
                    .await;
                let exit = match result {
                    Ok(exit) => exit,
                    Err(payload) => {
                        let message = panic_message(&payload);
                        tracing::error!(
                            run_id = %task_run_id,
                            panic = %message,
                            "run executor panicked; treating run as finished"
                        );
                        RunExit::Finished
                    }
                };
                sched.on_run_exited(&task_run_id, exit);
            });

            state.tasks.insert(run_id, handle);
        }
    }

    fn on_run_exited(&self, run_id: &RunId, exit: RunExit) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.tasks.remove(run_id);
        let starts = state.core.exited(run_id, exit);
        self.spawn_starts(&mut state, starts);
        if state.core.is_shutting_down() && state.tasks.is_empty() {
            self.shutdown_notify.notify_waiters();
        }
    }
}

#[async_trait]
impl Scheduler for FairScheduler {
    fn submit(&self, run: Run) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let starts = state.core.submit(run);
        self.spawn_starts(&mut state, starts);
    }

    fn cancel(&self, run_id: &RunId) {
        let token = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let (token, starts) = state.core.cancel(run_id);
            self.spawn_starts(&mut state, starts);
            token
        };
        if let Some(token) = token {
            token.cancel();
        }
    }

    async fn llm_slot(&self, agent: &str, session: &SessionKey) -> Permit {
        self.llm.acquire(agent, session).await
    }

    async fn tool_slot(&self, server: &str) -> Permit {
        if let Some(sem) = self.tools.get(server) {
            let permit = Arc::clone(sem)
                .acquire_owned()
                .await
                .expect("tool semaphore is never closed");
            Box::new(permit)
        } else {
            Box::new(())
        }
    }
}

fn panic_message(payload: &Box<dyn Any + Send>) -> &str {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "non-string panic payload"
    }
}
