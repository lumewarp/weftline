//! The agent loop: [`crate::ports::RunExecutor`] and [`crate::ports::CoreApi`].

mod prompt;
mod step;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use futures_util::FutureExt;
use serde_json::Value;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::ports::{
    Accepted, ApiError, CancelRun, CoreApi, CreateRun, DeltaSender, HookRunner, LlmClient,
    LlmError, ModelBefore, ResetSession, ResolveHook, RunBefore, RunExecutor, RunExit, Scheduler,
    SteerPolicy, Store, StoreError, StoreResult, ToolBefore, ToolInvocation, ToolProvider,
    UploadBlob,
};
use crate::settings::{AgentSettings, AgentToolSettings, Replay, Settings};
use crate::types::{
    BlobId, BlobMeta, CallId, ChatRequest, Delta, FailureCode, HookDecision, HookId, HookMode,
    HookPoint, HookReadPage, JsonObject, MAX_REQUEST_IMAGE_BYTES, MAX_REQUEST_IMAGES, MessageId,
    ModelBeforeReason, NewRun, PastRun, QualifiedTool, Run, RunError, RunId, RunImages, RunState,
    RunStatus, RunView, SessionKey, SessionReplacement, ToolCall, ToolOutcome, ToolResult,
    ToolSpec, WhenBusy,
};

use self::prompt::{
    ImageCandidate, RequestImages, build_messages, collect_image_candidates, prepare_tool_result,
};
use self::step::{NextStep, find_configured_tool, next_step};

const MAX_CONSECUTIVE_DB_FAILURES: u32 = 5;
const DB_BACKOFF_BASE: Duration = Duration::from_millis(50);
const DB_BACKOFF_MAX: Duration = Duration::from_secs(5);
const EXPIRY_MAX_SLEEP: Duration = Duration::from_secs(86_400);

/// Dependencies wired into [`Engine`].
pub struct EngineDeps {
    pub settings: Arc<Settings>,
    pub store: Arc<dyn Store>,
    pub llm: Arc<dyn LlmClient>,
    pub tools: Arc<dyn ToolProvider>,
    pub hooks: Arc<dyn HookRunner>,
    pub scheduler: Arc<dyn Scheduler>,
    pub deltas: DeltaSender,
}

/// Core runtime engine implementing [`RunExecutor`] and [`CoreApi`].
pub struct Engine {
    settings: Arc<Settings>,
    store: Arc<dyn Store>,
    llm: Arc<dyn LlmClient>,
    tools: Arc<dyn ToolProvider>,
    hooks: Arc<dyn HookRunner>,
    scheduler: Arc<dyn Scheduler>,
    deltas: DeltaSender,
    expiry_notify: Notify,
}

impl Engine {
    pub fn new(deps: EngineDeps) -> Arc<Self> {
        Arc::new(Self {
            settings: deps.settings,
            store: deps.store,
            llm: deps.llm,
            tools: deps.tools,
            hooks: deps.hooks,
            scheduler: deps.scheduler,
            deltas: deps.deltas,
            expiry_notify: Notify::new(),
        })
    }

    /// Call once before accepting work: expires overdue hooks, then submits
    /// every unfinished run in order of acceptance.
    pub async fn recover(&self) -> StoreResult<()> {
        self.store.expire_hooks(Utc::now()).await?;
        let runs = self.store.unfinished_runs().await?;
        if !runs.is_empty() {
            tracing::info!(runs = runs.len(), "picking up unfinished runs");
        }
        for run in runs {
            self.scheduler.submit(run);
        }
        self.expiry_notify.notify_one();
        Ok(())
    }

    /// Expires suspended hooks on time until `cancel` fires.
    pub async fn run_expiry(&self, cancel: CancellationToken) {
        let mut cursor_rx = self.store.watch_cursor();
        let mut cursor_open = true;
        let mut backoff = DB_BACKOFF_BASE;

        loop {
            if cancel.is_cancelled() {
                return;
            }

            let next = match self.store.next_expiry().await {
                Ok(ts) => ts,
                Err(err) => {
                    tracing::warn!(%err, "store error querying next expiry");
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(DB_BACKOFF_MAX);
                    continue;
                }
            };

            match next {
                Some(ts) => {
                    let now = Utc::now();
                    if ts <= now {
                        // Only now take the write lock, not after every event.
                        match self.expire_due_hooks(&cancel).await {
                            Ok(true) => {
                                backoff = DB_BACKOFF_BASE;
                                continue;
                            }
                            Ok(false) => {}
                            Err(err) => tracing::warn!(%err, "store error expiring hooks"),
                        }
                        // Failed, or due but not expired: never spin.
                        tokio::select! {
                            _ = cancel.cancelled() => return,
                            _ = tokio::time::sleep(backoff) => {}
                        }
                        backoff = (backoff * 2).min(DB_BACKOFF_MAX);
                        continue;
                    }
                    backoff = DB_BACKOFF_BASE;
                    let wait = (ts - now)
                        .to_std()
                        .unwrap_or(Duration::ZERO)
                        .min(EXPIRY_MAX_SLEEP);
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = tokio::time::sleep(wait) => {}
                        _ = self.expiry_notify.notified() => {}
                        res = cursor_rx.changed(), if cursor_open => {
                            if res.is_err() {
                                cursor_open = false;
                            }
                        }
                    }
                }
                None => {
                    backoff = DB_BACKOFF_BASE;
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = self.expiry_notify.notified() => {}
                        res = cursor_rx.changed(), if cursor_open => {
                            if res.is_err() {
                                cursor_open = false;
                            }
                        }
                    }
                }
            }
        }
    }

    /// Returns whether any run was resumed.
    async fn expire_due_hooks(&self, cancel: &CancellationToken) -> StoreResult<bool> {
        let resuming_ids = self.store.expire_hooks(Utc::now()).await?;
        let any = !resuming_ids.is_empty();
        for run_id in resuming_ids {
            tracing::info!(%run_id, "a hook decision is overdue; the run continues without it");
            submit_run_by_id(&self.store, &self.scheduler, &run_id, Some(cancel)).await;
        }
        Ok(any)
    }

    async fn handle_db_error(
        &self,
        run_id: &RunId,
        err: Box<dyn std::error::Error + Send + Sync>,
        db_failures: &mut u32,
    ) -> Option<RunExit> {
        *db_failures += 1;
        tracing::error!(
            run_id = %run_id,
            failures = *db_failures,
            error = %err,
            "database error in engine loop"
        );
        if *db_failures >= MAX_CONSECUTIVE_DB_FAILURES {
            let error = RunError {
                code: FailureCode::Internal,
                message: "database error".to_owned(),
            };
            // Only a stored outcome ends the run. Otherwise keep it, and with it
            // its session, until the database is back or the process stops.
            if let Ok(()) | Err(StoreError::NotFound) = self.store.fail_run(run_id, &error).await {
                return Some(RunExit::Finished);
            }
        }
        // Not cut short by a cancel: it needs the database as well.
        tokio::time::sleep(backoff_for(*db_failures)).await;
        None
    }

    async fn finish_tool_with_retry(
        &self,
        run_id: &RunId,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
        db_failures: &mut u32,
    ) -> Option<RunExit> {
        loop {
            match self.store.finish_tool(call_id, tool, result).await {
                Ok(()) | Err(StoreError::StaleState(_)) => {
                    *db_failures = 0;
                    return None;
                }
                Err(StoreError::NotFound) => return Some(RunExit::Finished),
                Err(StoreError::Database(err)) => {
                    if let Some(exit) = self.handle_db_error(run_id, err, db_failures).await {
                        return Some(exit);
                    }
                }
            }
        }
    }

    /// For a call that core ends itself, without asking the tool server.
    async fn end_unrun_call(
        &self,
        run_id: &RunId,
        call_id: &CallId,
        tool: &str,
        result: &ToolResult,
        db_failures: &mut u32,
    ) -> Option<RunExit> {
        // The text of a block comes from a plugin and may quote the arguments.
        let reason = (result.outcome != ToolOutcome::Blocked).then_some(result.text.as_str());
        // `tool` may be a name the model made up.
        tracing::warn!(?tool, %call_id, outcome = ?result.outcome, reason, "tool not run");
        self.finish_tool_with_retry(run_id, call_id, tool, result, db_failures)
            .await
    }

    /// Returns whether the configured model has `vision: true`.
    fn model_vision(&self, model: &str) -> bool {
        self.settings
            .models
            .get(model)
            .is_some_and(|cfg| cfg.vision)
    }

    /// Selects user and tool images for one model request under the unified
    /// count and byte budget, reading only metadata first and loading bytes
    /// solely for the images that will be sent.
    async fn load_request_images(
        &self,
        state: &RunState,
        history_slice: &[PastRun],
        replacement: Option<&SessionReplacement>,
        vision: bool,
    ) -> StoreResult<RequestImages> {
        let min_turn = replacement
            .filter(|rep| rep.through_run_seq == state.run.seq)
            .map_or(1, |rep| rep.through_turn_number.saturating_add(1));

        let tool_meta = if vision {
            self.store
                .tool_image_metadata(&state.run.id, min_turn)
                .await?
        } else {
            Vec::new()
        };

        let candidates = collect_image_candidates(state, history_slice, replacement, &tool_meta);
        if candidates.is_empty() {
            return Ok(RequestImages::default());
        }

        let mut unique_blob_ids: Vec<BlobId> = Vec::new();
        let mut seen_blobs: HashSet<BlobId> = HashSet::new();
        for c in &candidates {
            if let ImageCandidate::UserBlob { blob_id, .. } = c
                && seen_blobs.insert(blob_id.clone())
            {
                unique_blob_ids.push(blob_id.clone());
            }
        }

        let blob_meta_map = if unique_blob_ids.is_empty() {
            HashMap::new()
        } else {
            self.store.blob_metadata(&unique_blob_ids).await?
        };
        let blob_mimes: HashMap<BlobId, String> = blob_meta_map
            .iter()
            .map(|(id, meta)| (id.clone(), meta.mime_type.clone()))
            .collect();

        if !vision {
            return Ok(RequestImages {
                blob_mimes,
                ..RequestImages::default()
            });
        }

        let tool_size_map: HashMap<(CallId, usize), usize> = tool_meta
            .iter()
            .map(|m| ((m.call_id.clone(), m.position), m.size))
            .collect();

        let mut kept_user_occurrences: HashSet<usize> = HashSet::new();
        let mut selected_blob_ids: Vec<BlobId> = Vec::new();
        let mut selected_blob_set: HashSet<BlobId> = HashSet::new();
        let mut selected_tool_keys: Vec<(CallId, usize)> = Vec::new();
        let mut tool_omitted = 0usize;
        let mut kept_count = 0usize;
        let mut kept_bytes = 0usize;
        let mut stopped = false;

        for candidate in candidates.iter().rev() {
            if stopped {
                if matches!(candidate, ImageCandidate::ToolImage { .. }) {
                    tool_omitted += 1;
                }
                continue;
            }
            let size = match candidate {
                ImageCandidate::UserBlob { blob_id, .. } => match blob_meta_map.get(blob_id) {
                    Some(meta) => meta.size,
                    None => continue,
                },
                ImageCandidate::ToolImage { call_id, position } => {
                    match tool_size_map.get(&(call_id.clone(), *position)) {
                        Some(&sz) => sz,
                        None => continue,
                    }
                }
            };
            if kept_count >= MAX_REQUEST_IMAGES
                || kept_bytes.saturating_add(size) > MAX_REQUEST_IMAGE_BYTES
            {
                stopped = true;
                if matches!(candidate, ImageCandidate::ToolImage { .. }) {
                    tool_omitted += 1;
                }
                continue;
            }
            kept_count += 1;
            kept_bytes = kept_bytes.saturating_add(size);
            match candidate {
                ImageCandidate::UserBlob {
                    occurrence,
                    blob_id,
                } => {
                    kept_user_occurrences.insert(*occurrence);
                    if selected_blob_set.insert(blob_id.clone()) {
                        selected_blob_ids.push(blob_id.clone());
                    }
                }
                ImageCandidate::ToolImage { call_id, position } => {
                    selected_tool_keys.push((call_id.clone(), *position));
                }
            }
        }

        selected_tool_keys.reverse();

        let blobs = if selected_blob_ids.is_empty() {
            HashMap::new()
        } else {
            self.store.load_blobs(&selected_blob_ids).await?
        };
        let tool_by_call = if selected_tool_keys.is_empty() {
            BTreeMap::new()
        } else {
            self.store
                .load_selected_tool_images(&selected_tool_keys)
                .await?
        };

        Ok(RequestImages {
            kept_user_occurrences,
            blobs,
            blob_mimes,
            tool_images: RunImages {
                by_call: tool_by_call,
                omitted: tool_omitted,
            },
        })
    }

    /// Logs the call, but neither its arguments nor its result.
    async fn call_tool(
        &self,
        invocation: ToolInvocation,
        cancel: &CancellationToken,
    ) -> ToolResult {
        let tool = invocation.tool.clone();
        let call_id = invocation.call_id.clone();
        let accept_images = invocation.accept_images;
        tracing::info!(%tool, %call_id, "calling tool");
        let started = Instant::now();
        let mut result = self.tools.call(invocation, cancel).await;
        if !accept_images {
            result.images.clear();
        }
        let image_bytes: usize = result.images.iter().map(|img| img.data.len()).sum();
        tracing::info!(
            %tool,
            %call_id,
            outcome = ?result.outcome,
            elapsed_ms = millis(started),
            bytes = result.text.len(),
            images = result.images.len(),
            image_bytes,
            "tool finished"
        );
        result
    }

    async fn handle_started_call(
        &self,
        state: &RunState,
        agent: &AgentSettings,
        call: &ToolCall,
        db_failures: &mut u32,
        cancel: &CancellationToken,
    ) -> Option<RunExit> {
        let specs = match self.fetch_specs(&state.run.agent, cancel).await {
            Some(specs) => specs,
            None => return None,
        };

        let qt = resolve_tool_for_started(agent, &specs, &call.wire_name);
        let tool_cfg = qt.as_ref().and_then(|q| agent.tools.get(q));

        match (qt.as_ref(), tool_cfg, call.frozen_arguments.as_ref()) {
            // Both then and now: the first attempt was made under the old rule.
            (Some(tool), Some(cfg), Some(frozen_args))
                if call.replay_safe && cfg.replay == Replay::Safe =>
            {
                let bound = match self.tools.bound(&state.run.agent, tool, &state.run) {
                    Ok(bound) => bound,
                    Err(missing) => {
                        let result = prepare_tool_result(
                            ToolResult::text(
                                ToolOutcome::Error,
                                format!("missing required context key: {}", missing.0),
                            ),
                            agent.max_tool_result_bytes,
                        );
                        return self
                            .end_unrun_call(
                                &state.run.id,
                                &call.id,
                                &tool.to_string(),
                                &result,
                                db_failures,
                            )
                            .await;
                    }
                };

                if settings_changed(call, cfg, &bound) {
                    let result = prepare_tool_result(
                        ToolResult::text(ToolOutcome::Unknown, SETTINGS_CHANGED),
                        agent.max_tool_result_bytes,
                    );
                    return self
                        .end_unrun_call(
                            &state.run.id,
                            &call.id,
                            &tool.to_string(),
                            &result,
                            db_failures,
                        )
                        .await;
                }

                let permit = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return None,
                    p = self.scheduler.tool_slot(&tool.server) => p,
                };
                if cancel.is_cancelled() {
                    drop(permit);
                    return None;
                }

                // Replay safe tool without calling `start_tool` again.
                let accept_images = self.model_vision(&agent.model);
                let raw_result = self
                    .call_tool(
                        ToolInvocation {
                            agent: state.run.agent.clone(),
                            tool: tool.clone(),
                            run_id: state.run.id.clone(),
                            call_id: call.id.clone(),
                            arguments: frozen_args.clone(),
                            bound,
                            accept_images,
                        },
                        cancel,
                    )
                    .await;
                drop(permit);

                let result = prepare_tool_result(raw_result, agent.max_tool_result_bytes);
                self.finish_tool_with_retry(
                    &state.run.id,
                    &call.id,
                    &tool.to_string(),
                    &result,
                    db_failures,
                )
                .await
            }
            _ => {
                let tool_name = qt
                    .as_ref()
                    .map_or_else(|| call.wire_name.clone(), ToString::to_string);
                let reason = if tool_cfg.is_none() {
                    format!("tool '{tool_name}' is no longer configured; execution was interrupted")
                } else {
                    "tool execution was interrupted before a result was recorded".to_owned()
                };
                let result = prepare_tool_result(
                    ToolResult::text(ToolOutcome::Unknown, reason),
                    agent.max_tool_result_bytes,
                );
                self.end_unrun_call(&state.run.id, &call.id, &tool_name, &result, db_failures)
                    .await
            }
        }
    }

    async fn handle_pending_call(
        &self,
        state: &RunState,
        agent: &AgentSettings,
        call: &ToolCall,
        db_failures: &mut u32,
        cancel: &CancellationToken,
    ) -> Option<RunExit> {
        let specs = match self.fetch_specs(&state.run.agent, cancel).await {
            Some(specs) => specs,
            None => return None,
        };

        let offered = specs
            .iter()
            .find(|s| s.wire_name == call.wire_name)
            .and_then(|s| Some((s.tool.clone(), agent.tools.get(&s.tool)?)));
        let Some((tool, tool_cfg)) = offered else {
            let (tool_name, text) = match find_configured_tool(agent, &call.wire_name) {
                Some((qt, _)) => (
                    qt.to_string(),
                    format!("tool '{qt}' is unavailable right now"),
                ),
                None => (
                    call.wire_name.clone(),
                    format!("no such tool: {}", call.wire_name),
                ),
            };
            let result = prepare_tool_result(
                ToolResult::text(ToolOutcome::Error, text),
                agent.max_tool_result_bytes,
            );
            return self
                .end_unrun_call(&state.run.id, &call.id, &tool_name, &result, db_failures)
                .await;
        };

        let mut arguments: JsonObject = if let Some(frozen) = &call.frozen_arguments {
            frozen.clone()
        } else {
            match serde_json::from_str::<Value>(&call.raw_arguments) {
                Ok(Value::Object(map)) => map,
                Ok(_) => {
                    let result = prepare_tool_result(
                        ToolResult::text(
                            ToolOutcome::Error,
                            "invalid tool arguments: expected a JSON object",
                        ),
                        agent.max_tool_result_bytes,
                    );
                    return self
                        .end_unrun_call(
                            &state.run.id,
                            &call.id,
                            &tool.to_string(),
                            &result,
                            db_failures,
                        )
                        .await;
                }
                Err(err) => {
                    let result = prepare_tool_result(
                        ToolResult::text(
                            ToolOutcome::Error,
                            format!("invalid tool arguments: not a JSON object ({err})"),
                        ),
                        agent.max_tool_result_bytes,
                    );
                    return self
                        .end_unrun_call(
                            &state.run.id,
                            &call.id,
                            &tool.to_string(),
                            &result,
                            db_failures,
                        )
                        .await;
                }
            }
        };

        let bound = match self.tools.bound(&state.run.agent, &tool, &state.run) {
            Ok(bound) => bound,
            Err(missing) => {
                let result = prepare_tool_result(
                    ToolResult::text(
                        ToolOutcome::Error,
                        format!("missing required context key: {}", missing.0),
                    ),
                    agent.max_tool_result_bytes,
                );
                return self
                    .end_unrun_call(
                        &state.run.id,
                        &call.id,
                        &tool.to_string(),
                        &result,
                        db_failures,
                    )
                    .await;
            }
        };

        if settings_changed(call, tool_cfg, &bound) {
            // Whoever approved the call saw other values.
            let result = prepare_tool_result(
                ToolResult::text(ToolOutcome::Error, SETTINGS_CHANGED),
                agent.max_tool_result_bytes,
            );
            return self
                .end_unrun_call(
                    &state.run.id,
                    &call.id,
                    &tool.to_string(),
                    &result,
                    db_failures,
                )
                .await;
        }
        // Core's values win anyway. Hooks must not be shown a forged one.
        arguments.retain(|key, _| !tool_cfg.bind.contains_key(key));

        let hook_outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => return None,
            res = self.hooks.tool_before(&state.run, call, &tool, arguments, &bound) => res,
        };

        let frozen_args = match hook_outcome {
            Ok(ToolBefore::Proceed(args)) => args,
            Ok(ToolBefore::Blocked { reason }) => {
                let result = prepare_tool_result(
                    ToolResult::text(ToolOutcome::Blocked, reason),
                    agent.max_tool_result_bytes,
                );
                return self
                    .end_unrun_call(
                        &state.run.id,
                        &call.id,
                        &tool.to_string(),
                        &result,
                        db_failures,
                    )
                    .await;
            }
            Ok(ToolBefore::Suspended) => {
                *db_failures = 0;
                self.expiry_notify.notify_one();
                return None;
            }
            Err(StoreError::StaleState(_)) => {
                *db_failures = 0;
                return None;
            }
            Err(StoreError::NotFound) => return Some(RunExit::Finished),
            Err(StoreError::Database(err)) => {
                return self.handle_db_error(&state.run.id, err, db_failures).await;
            }
        };

        // Take the tool slot BEFORE `start_tool`, so waiting never looks like running.
        let permit = tokio::select! {
            biased;
            _ = cancel.cancelled() => return None,
            p = self.scheduler.tool_slot(&tool.server) => p,
        };
        if cancel.is_cancelled() {
            drop(permit);
            return None;
        }

        match self
            .store
            .start_tool(&call.id, &tool, tool_cfg.replay)
            .await
        {
            Ok(()) => {
                *db_failures = 0;
            }
            Err(StoreError::StaleState(_)) => {
                drop(permit);
                *db_failures = 0;
                return None;
            }
            Err(StoreError::NotFound) => {
                drop(permit);
                return Some(RunExit::Finished);
            }
            Err(StoreError::Database(err)) => {
                drop(permit);
                return self.handle_db_error(&state.run.id, err, db_failures).await;
            }
        }

        // Pass `cancel` on to `ToolProvider::call` and await it to completion.
        let accept_images = self.model_vision(&agent.model);
        let raw_result = self
            .call_tool(
                ToolInvocation {
                    agent: state.run.agent.clone(),
                    tool: tool.clone(),
                    run_id: state.run.id.clone(),
                    call_id: call.id.clone(),
                    arguments: frozen_args,
                    bound,
                    accept_images,
                },
                cancel,
            )
            .await;
        drop(permit);

        let result = prepare_tool_result(raw_result, agent.max_tool_result_bytes);
        self.finish_tool_with_retry(
            &state.run.id,
            &call.id,
            &tool.to_string(),
            &result,
            db_failures,
        )
        .await
    }

    async fn handle_llm_turn(
        &self,
        state: &RunState,
        agent: &AgentSettings,
        turn_number: u32,
        db_failures: &mut u32,
        cancel: &CancellationToken,
    ) -> Option<RunExit> {
        let full_history = match self.store.history(&state.run, agent.history_runs).await {
            Ok(h) => h,
            Err(StoreError::StaleState(_)) => {
                *db_failures = 0;
                return None;
            }
            Err(StoreError::NotFound) => return Some(RunExit::Finished),
            Err(StoreError::Database(err)) => {
                return self.handle_db_error(&state.run.id, err, db_failures).await;
            }
        };

        let tools = match self.fetch_specs(&state.run.agent, cancel).await {
            Some(specs) => specs,
            None => return None,
        };

        // Deliver any pending steered messages for this turn before `model.before`
        // hooks run so hooks and `hook.read` see them.
        let newly_delivered = match self.store.deliver_steered(&state.run.id, turn_number).await {
            Ok(msgs) => msgs,
            Err(StoreError::StaleState(_)) => {
                *db_failures = 0;
                return None;
            }
            Err(StoreError::NotFound) => return Some(RunExit::Finished),
            Err(StoreError::Database(err)) => {
                return self.handle_db_error(&state.run.id, err, db_failures).await;
            }
        };
        let owned_state;
        let state = if newly_delivered.is_empty() {
            state
        } else {
            let mut updated = state.clone();
            for msg in newly_delivered {
                if let Some(existing) = updated.steered.iter_mut().find(|m| m.id == msg.id) {
                    existing.delivered_turn = msg.delivered_turn;
                } else {
                    updated.steered.push(msg);
                }
            }
            updated.steered.sort_by_key(|m| m.id);
            owned_state = updated;
            &owned_state
        };

        let has_model_before = agent
            .hooks
            .iter()
            .any(|h| h.point == HookPoint::ModelBefore);

        let usage = if has_model_before {
            if let Some(last_turn) = state.turns.last() {
                last_turn.usage
            } else {
                match self.store.latest_session_usage(&state.run).await {
                    Ok(u) => u,
                    Err(StoreError::StaleState(_)) => {
                        *db_failures = 0;
                        return None;
                    }
                    Err(StoreError::NotFound) => return Some(RunExit::Finished),
                    Err(StoreError::Database(err)) => {
                        return self.handle_db_error(&state.run.id, err, db_failures).await;
                    }
                }
            }
        } else {
            None
        };

        let mut replacement = if has_model_before {
            let outcome = tokio::select! {
                biased;
                _ = cancel.cancelled() => return None,
                res = self.hooks.model_before(
                    state,
                    turn_number,
                    ModelBeforeReason::Turn,
                    &full_history,
                    usage,
                ) => res,
            };
            match outcome {
                Ok(ModelBefore::Proceed { replacement, .. }) => replacement,
                Ok(ModelBefore::Blocked { reason }) => {
                    let err = RunError {
                        code: FailureCode::BlockedByHook,
                        message: reason,
                    };
                    return self.fail_run_step(&state.run.id, &err, db_failures).await;
                }
                Err(StoreError::StaleState(_)) => {
                    *db_failures = 0;
                    return None;
                }
                Err(StoreError::NotFound) => return Some(RunExit::Finished),
                Err(StoreError::Database(err)) => {
                    return self.handle_db_error(&state.run.id, err, db_failures).await;
                }
            }
        } else {
            match self.store.session_replacement(&state.run.session).await {
                Ok(rep) => rep,
                Err(StoreError::StaleState(_)) => {
                    *db_failures = 0;
                    return None;
                }
                Err(StoreError::NotFound) => return Some(RunExit::Finished),
                Err(StoreError::Database(err)) => {
                    return self.handle_db_error(&state.run.id, err, db_failures).await;
                }
            }
        };

        let mut keep = full_history.len();
        let mut asked_too_long = false;

        loop {
            if cancel.is_cancelled() {
                return None;
            }

            let history_slice = &full_history[full_history.len() - keep..];
            let vision = self.model_vision(&agent.model);
            let request_images = match self
                .load_request_images(state, history_slice, replacement.as_ref(), vision)
                .await
            {
                Ok(images) => images,
                Err(StoreError::StaleState(_)) => {
                    *db_failures = 0;
                    return None;
                }
                Err(StoreError::NotFound) => return Some(RunExit::Finished),
                Err(StoreError::Database(err)) => {
                    return self.handle_db_error(&state.run.id, err, db_failures).await;
                }
            };

            let messages = build_messages(
                &agent.prompt,
                state,
                history_slice,
                replacement.as_ref(),
                &request_images,
            );
            let request = ChatRequest {
                model: agent.model.clone(),
                messages,
                tools: tools.clone(),
            };
            let message_id = MessageId::generate();
            let queued = Instant::now();

            let permit = tokio::select! {
                biased;
                _ = cancel.cancelled() => return None,
                p = self.scheduler.llm_slot(&state.run.agent, &state.run.session) => p,
            };
            if cancel.is_cancelled() {
                drop(permit);
                return None;
            }

            tracing::debug!(
                turn = turn_number,
                model = %agent.model,
                messages = request.messages.len(),
                tools = request.tools.len(),
                waited_ms = millis(queued),
                "calling model"
            );
            let started = Instant::now();
            let first_text = OnceLock::new();

            let deltas = self.deltas.clone();
            let agent_name = state.run.agent.clone();
            let session = state.run.session.clone();
            let run_id = state.run.id.clone();
            let msg_id = message_id.clone();
            let first_text_ref = &first_text;
            let on_text = move |chunk: &str| {
                if chunk.is_empty() {
                    return;
                }
                first_text_ref.get_or_init(|| millis(started));
                let _ = deltas.send(Arc::new(Delta {
                    agent: agent_name.clone(),
                    session: session.clone(),
                    run_id: run_id.clone(),
                    message_id: msg_id.clone(),
                    turn: turn_number,
                    text: chunk.to_owned(),
                }));
            };

            let chat_res = tokio::select! {
                biased;
                _ = cancel.cancelled() => Err(LlmError::Cancelled),
                res = self.llm.chat(request, &on_text, cancel) => res,
            };

            // Release the LLM slot before persisting or retrying.
            drop(permit);

            match chat_res {
                Ok(reply) => {
                    tracing::info!(
                        turn = turn_number,
                        model = %agent.model,
                        elapsed_ms = millis(started),
                        first_text_ms = first_text.get(),
                        prompt_tokens = reply.usage.and_then(|u| u.prompt_tokens),
                        completion_tokens = reply.usage.and_then(|u| u.completion_tokens),
                        tool_calls = reply.calls.len(),
                        "model replied"
                    );
                    if cancel.is_cancelled() {
                        return None;
                    }
                    loop {
                        if cancel.is_cancelled() {
                            return None;
                        }
                        match self
                            .store
                            .record_reply(&state.run.id, turn_number, &message_id, &reply)
                            .await
                        {
                            Ok(_) | Err(StoreError::StaleState(_)) => {
                                *db_failures = 0;
                                return None;
                            }
                            Err(StoreError::NotFound) => return Some(RunExit::Finished),
                            Err(StoreError::Database(err)) => {
                                if let Some(exit) =
                                    self.handle_db_error(&state.run.id, err, db_failures).await
                                {
                                    return Some(exit);
                                }
                            }
                        }
                    }
                }
                Err(LlmError::Cancelled) => return None,
                Err(LlmError::ContextTooLong(msg)) => {
                    if !asked_too_long && has_model_before {
                        asked_too_long = true;
                        let outcome = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return None,
                            res = self.hooks.model_before(
                                state,
                                turn_number,
                                ModelBeforeReason::TooLong,
                                &full_history,
                                usage,
                            ) => res,
                        };
                        match outcome {
                            Ok(ModelBefore::Proceed {
                                replacement: new_rep,
                                replaced_any,
                            }) => {
                                replacement = new_rep;
                                if replaced_any {
                                    continue;
                                }
                            }
                            Ok(ModelBefore::Blocked { reason }) => {
                                let err = RunError {
                                    code: FailureCode::BlockedByHook,
                                    message: reason,
                                };
                                return self.fail_run_step(&state.run.id, &err, db_failures).await;
                            }
                            Err(StoreError::StaleState(_)) => {
                                *db_failures = 0;
                                return None;
                            }
                            Err(StoreError::NotFound) => return Some(RunExit::Finished),
                            Err(StoreError::Database(err)) => {
                                return self.handle_db_error(&state.run.id, err, db_failures).await;
                            }
                        }
                    }

                    if keep > 0 {
                        keep /= 2;
                        tracing::warn!(
                            history_runs = keep,
                            "conversation is too long for the model; retrying with less history"
                        );
                        continue;
                    }
                    let err = RunError {
                        code: FailureCode::ContextTooLong,
                        message: msg,
                    };
                    return self.fail_run_step(&state.run.id, &err, db_failures).await;
                }
                Err(LlmError::Failed(msg)) => {
                    let err = RunError {
                        code: FailureCode::LlmError,
                        message: msg,
                    };
                    return self.fail_run_step(&state.run.id, &err, db_failures).await;
                }
            }
        }
    }

    async fn fail_run_step(
        &self,
        run_id: &RunId,
        error: &RunError,
        db_failures: &mut u32,
    ) -> Option<RunExit> {
        match self.store.fail_run(run_id, error).await {
            Ok(()) => {
                // Not the reason of a block: a plugin wrote it.
                let reason =
                    (error.code != FailureCode::BlockedByHook).then_some(error.message.as_str());
                tracing::warn!(code = ?error.code, reason, "run failed");
                Some(RunExit::Finished)
            }
            Err(StoreError::StaleState(_)) => {
                *db_failures = 0;
                None
            }
            Err(StoreError::NotFound) => Some(RunExit::Finished),
            Err(StoreError::Database(err)) => self.handle_db_error(run_id, err, db_failures).await,
        }
    }

    async fn fetch_specs(&self, agent: &str, cancel: &CancellationToken) -> Option<Vec<ToolSpec>> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            specs = self.tools.specs(agent) => Some(specs),
        }
    }
}

#[async_trait]
impl RunExecutor for Engine {
    async fn execute(&self, run: Run, cancel: CancellationToken) -> RunExit {
        let run_id = run.id;
        // An error span, so that warnings keep the run id under any filter.
        let span = tracing::error_span!("run", id = %run_id, agent = %run.agent);
        let looped = AssertUnwindSafe(self.run_loop(run_id.clone(), cancel)).catch_unwind();
        if let Ok(exit) = looped.instrument(span).await {
            return exit;
        }
        // A bug. The session is about to be freed, so the run must not stay
        // `running` in the store.
        tracing::error!(%run_id, "engine panicked; failing the run");
        self.end_after_panic(&run_id).await
    }
}

impl Engine {
    async fn run_loop(&self, run_id: RunId, cancel: CancellationToken) -> RunExit {
        let mut db_failures: u32 = 0;
        let mut reloaded_after_cancel = false;
        let mut first_look = true;

        loop {
            let state = match self.store.load_run(&run_id).await {
                // Reading is not progress: only a successful write resets the count.
                Ok(state) => state,
                Err(StoreError::NotFound) => {
                    tracing::warn!(run_id = %run_id, "run disappeared from store");
                    return RunExit::Finished;
                }
                Err(StoreError::StaleState(_)) => {
                    db_failures = 0;
                    continue;
                }
                Err(StoreError::Database(err)) => {
                    if let Some(exit) = self.handle_db_error(&run_id, err, &mut db_failures).await {
                        return exit;
                    }
                    continue;
                }
            };

            if std::mem::take(&mut first_look) && state.run.status == RunStatus::Running {
                tracing::info!(turns = state.turns.len(), "continuing an interrupted run");
            }

            if cancel.is_cancelled() {
                match state.run.status {
                    s if s.is_terminal() => return RunExit::Finished,
                    RunStatus::Cancelling => match self.store.finish_cancel(&run_id).await {
                        Ok(()) => {
                            tracing::info!("run cancelled");
                            return RunExit::Finished;
                        }
                        Err(StoreError::StaleState(_)) => {
                            db_failures = 0;
                            continue;
                        }
                        Err(StoreError::NotFound) => return RunExit::Finished,
                        Err(StoreError::Database(err)) => {
                            if let Some(exit) =
                                self.handle_db_error(&run_id, err, &mut db_failures).await
                            {
                                return exit;
                            }
                            continue;
                        }
                    },
                    RunStatus::Suspended => return RunExit::Suspended,
                    // The cancel is stored before the token fires, but maybe
                    // after this state was read.
                    _ if !reloaded_after_cancel => {
                        reloaded_after_cancel = true;
                        continue;
                    }
                    other => {
                        tracing::warn!(
                            run_id = %run_id,
                            status = ?other,
                            "cancel fired while run is not cancelling; stopping without starting new work"
                        );
                        return RunExit::Finished;
                    }
                }
            }

            match next_step(&state, &self.settings) {
                NextStep::Exit(exit) => return exit,
                NextStep::BeginRun => match self.store.begin_run(&run_id).await {
                    Ok(()) => {
                        db_failures = 0;
                        if state.run.status == RunStatus::Resuming {
                            tracing::info!("run resumed");
                        } else {
                            tracing::info!("run started");
                        }
                    }
                    Err(StoreError::StaleState(_)) => {
                        db_failures = 0;
                    }
                    Err(StoreError::NotFound) => return RunExit::Finished,
                    Err(StoreError::Database(err)) => {
                        if let Some(exit) =
                            self.handle_db_error(&run_id, err, &mut db_failures).await
                        {
                            return exit;
                        }
                    }
                },
                NextStep::FinishCancel => match self.store.finish_cancel(&run_id).await {
                    Ok(()) => {
                        tracing::info!("run cancelled");
                        return RunExit::Finished;
                    }
                    Err(StoreError::StaleState(_)) => {
                        db_failures = 0;
                    }
                    Err(StoreError::NotFound) => return RunExit::Finished,
                    Err(StoreError::Database(err)) => {
                        if let Some(exit) =
                            self.handle_db_error(&run_id, err, &mut db_failures).await
                        {
                            return exit;
                        }
                    }
                },
                NextStep::CompleteRun => match self.store.complete_run(&run_id).await {
                    Ok(()) => {
                        tracing::info!(turns = state.turns.len(), "run completed");
                        return RunExit::Finished;
                    }
                    Err(StoreError::StaleState(_)) => {
                        db_failures = 0;
                    }
                    Err(StoreError::NotFound) => return RunExit::Finished,
                    Err(StoreError::Database(err)) => {
                        if let Some(exit) =
                            self.handle_db_error(&run_id, err, &mut db_failures).await
                        {
                            return exit;
                        }
                    }
                },
                NextStep::Fail(err) => {
                    if let Some(exit) = self.fail_run_step(&run_id, &err, &mut db_failures).await {
                        return exit;
                    }
                }
                NextStep::RunBefore => {
                    let res = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => continue,
                        res = self.hooks.run_before(&state) => res,
                    };
                    match res {
                        Ok(RunBefore::Proceed(_)) => {
                            db_failures = 0;
                        }
                        Ok(RunBefore::Blocked { reason }) => {
                            let err = RunError {
                                code: FailureCode::BlockedByHook,
                                message: reason,
                            };
                            if let Some(exit) =
                                self.fail_run_step(&run_id, &err, &mut db_failures).await
                            {
                                return exit;
                            }
                        }
                        Ok(RunBefore::Suspended) => {
                            db_failures = 0;
                            self.expiry_notify.notify_one();
                            // Reload on next iteration; returns Suspended only if store says so.
                        }
                        Err(StoreError::StaleState(_)) => {
                            db_failures = 0;
                        }
                        Err(StoreError::NotFound) => return RunExit::Finished,
                        Err(StoreError::Database(err)) => {
                            if let Some(exit) =
                                self.handle_db_error(&run_id, err, &mut db_failures).await
                            {
                                return exit;
                            }
                        }
                    }
                }
                NextStep::ResumeStartedCall {
                    turn_index,
                    call_index,
                } => {
                    let agent = &self.settings.agents[&state.run.agent];
                    let call = &state.turns[turn_index].calls[call_index];
                    if let Some(exit) = self
                        .handle_started_call(&state, agent, call, &mut db_failures, &cancel)
                        .await
                    {
                        return exit;
                    }
                }
                NextStep::HandlePendingCall {
                    turn_index,
                    call_index,
                } => {
                    let agent = &self.settings.agents[&state.run.agent];
                    let call = &state.turns[turn_index].calls[call_index];
                    if let Some(exit) = self
                        .handle_pending_call(&state, agent, call, &mut db_failures, &cancel)
                        .await
                    {
                        return exit;
                    }
                }
                NextStep::CallLlm { turn_number } => {
                    let agent = &self.settings.agents[&state.run.agent];
                    if let Some(exit) = self
                        .handle_llm_turn(&state, agent, turn_number, &mut db_failures, &cancel)
                        .await
                    {
                        return exit;
                    }
                }
            }
        }
    }

    /// Brings a run whose task panicked to a state the scheduler may act on.
    async fn end_after_panic(&self, run_id: &RunId) -> RunExit {
        let error = RunError {
            code: FailureCode::Internal,
            message: "internal error".to_owned(),
        };
        let mut attempt = 0;
        loop {
            match self.try_end_after_panic(run_id, &error).await {
                Ok(Some(exit)) => return exit,
                Err(StoreError::NotFound) => return RunExit::Finished,
                // The state changed in between: look again.
                Ok(None) | Err(StoreError::StaleState(_)) => {}
                Err(StoreError::Database(err)) => {
                    attempt += 1;
                    tracing::error!(%run_id, %err, "cannot store the end of a panicked run");
                    tokio::time::sleep(backoff_for(attempt)).await;
                }
            }
        }
    }

    async fn try_end_after_panic(
        &self,
        run_id: &RunId,
        error: &RunError,
    ) -> StoreResult<Option<RunExit>> {
        match self.store.load_run(run_id).await?.run.status {
            RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled => {
                return Ok(Some(RunExit::Finished));
            }
            // Already safe in the store; a decision or the deadline resumes it.
            RunStatus::Suspended => return Ok(Some(RunExit::Suspended)),
            RunStatus::Cancelling => self.store.finish_cancel(run_id).await?,
            RunStatus::Running => self.store.fail_run(run_id, error).await?,
            RunStatus::Queued | RunStatus::Resuming => {
                self.store.begin_run(run_id).await?;
                return Ok(None);
            }
        }
        Ok(Some(RunExit::Finished))
    }
}

#[async_trait]
impl CoreApi for Engine {
    async fn start_run(&self, new: NewRun) -> Result<Accepted, ApiError> {
        let store = Arc::clone(&self.store);
        let scheduler = Arc::clone(&self.scheduler);
        let queue_max = self.settings.limits.queue_max;
        let per_context = self.settings.limits.per_context.clone();
        let was_steer = new.when_busy == WhenBusy::Steer;
        let steer_policy = self
            .settings
            .agents
            .get(&new.agent)
            .map(|agent| SteerPolicy {
                has_run_before_gate: agent
                    .hooks
                    .iter()
                    .any(|h| h.point == HookPoint::RunBefore && h.mode == HookMode::Gate),
                max_turns: agent.max_turns,
                model_vision: self.model_vision(&agent.model),
            });

        // Spawn so a dropped caller never leaves a committed run unsubmitted.
        let handle = tokio::spawn(async move {
            match store
                .create_run(new, queue_max, &per_context, steer_policy)
                .await
            {
                Ok(CreateRun::Created(run)) => {
                    let accepted = Accepted {
                        run_id: run.id.clone(),
                        status: run.status,
                        duplicate: false,
                        steered: was_steer.then_some(false),
                    };
                    tracing::info!(
                        run_id = %run.id,
                        agent = %run.agent,
                        session = %run.session,
                        "run accepted"
                    );
                    scheduler.submit(run);
                    Ok(accepted)
                }
                Ok(CreateRun::Steered { run_id, status }) => {
                    tracing::info!(%run_id, status = ?status, "run steered");
                    Ok(Accepted {
                        run_id,
                        status,
                        duplicate: false,
                        steered: Some(true),
                    })
                }
                Ok(CreateRun::Duplicate {
                    run_id,
                    status,
                    steered,
                }) => {
                    if steered != Some(true) && status == RunStatus::Queued {
                        // The first request may have failed after its commit. The
                        // scheduler ignores a run it already has.
                        submit_run_by_id(&store, &scheduler, &run_id, None).await;
                    }
                    Ok(Accepted {
                        run_id,
                        status,
                        duplicate: true,
                        steered,
                    })
                }
                Ok(CreateRun::Conflict) => Err(ApiError::Conflict),
                Ok(CreateRun::Busy) => Err(ApiError::Busy),
                Ok(CreateRun::BlobNotFound) => Err(ApiError::NotFound),
                Ok(CreateRun::VisionDisabled) => Err(ApiError::Invalid(
                    "model does not support image inputs".into(),
                )),
                Ok(CreateRun::Overloaded) => {
                    tracing::warn!("run refused: too many runs are waiting");
                    Err(ApiError::Overloaded)
                }
                Err(err) => {
                    tracing::error!(%err, "store error in start_run");
                    Err(ApiError::Internal)
                }
            }
        });

        handle.await.unwrap_or_else(|err| {
            tracing::error!(%err, "start_run task failed");
            Err(ApiError::Internal)
        })
    }

    async fn cancel_run(&self, plugin: &str, run_id: &RunId) -> Result<RunStatus, ApiError> {
        let store = Arc::clone(&self.store);
        let scheduler = Arc::clone(&self.scheduler);
        let plugin = plugin.to_owned();
        let run_id = run_id.clone();

        // Spawn so a dropped caller still notifies the scheduler after commit.
        let handle = tokio::spawn(async move {
            match store.request_cancel(&plugin, &run_id).await {
                Ok(CancelRun::NotFound) => Err(ApiError::NotFound),
                Ok(CancelRun::AlreadyFinished(status)) => Ok(status),
                Ok(CancelRun::Cancelled) => {
                    tracing::info!(%run_id, "run cancelled before it was active");
                    scheduler.cancel(&run_id);
                    Ok(RunStatus::Cancelled)
                }
                Ok(CancelRun::Cancelling) => {
                    tracing::info!(%run_id, "cancel requested");
                    scheduler.cancel(&run_id);
                    Ok(RunStatus::Cancelling)
                }
                Err(err) => {
                    tracing::error!(%err, run_id = %run_id, "store error in cancel_run");
                    Err(ApiError::Internal)
                }
            }
        });

        handle.await.unwrap_or_else(|err| {
            tracing::error!(%err, "cancel_run task failed");
            Err(ApiError::Internal)
        })
    }

    async fn get_run(&self, plugin: &str, run_id: &RunId) -> Result<RunView, ApiError> {
        match self.store.get_run(plugin, run_id).await {
            Ok(Some(view)) => Ok(view),
            Ok(None) => Err(ApiError::NotFound),
            Err(err) => {
                tracing::error!(%err, run_id = %run_id, "store error in get_run");
                Err(ApiError::Internal)
            }
        }
    }

    async fn reset_session(&self, session: &SessionKey) -> Result<(), ApiError> {
        match self.store.reset_session(session).await {
            Ok(ResetSession::Done) => {
                tracing::info!(%session, "session reset");
                Ok(())
            }
            Ok(ResetSession::Busy) => Err(ApiError::Busy),
            Ok(ResetSession::NotFound) => Err(ApiError::NotFound),
            Err(err) => {
                tracing::error!(%err, session = %session, "store error in reset_session");
                Err(ApiError::Internal)
            }
        }
    }

    async fn resolve_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        decision: HookDecision,
        by: Option<String>,
    ) -> Result<(), ApiError> {
        let store = Arc::clone(&self.store);
        let scheduler = Arc::clone(&self.scheduler);
        let plugin = plugin.to_owned();
        let hook_id = hook_id.clone();

        // Spawn so a dropped caller still submits a resuming run after commit.
        let handle = tokio::spawn(async move {
            match store
                .resolve_hook(&plugin, &hook_id, &decision, by.as_deref(), Utc::now())
                .await
            {
                Ok(ResolveHook::NotFound) => Err(ApiError::NotFound),
                Ok(ResolveHook::AlreadyResolved) => Err(ApiError::AlreadyResolved),
                Ok(ResolveHook::Recorded) => {
                    tracing::info!(%plugin, %hook_id, decision = decision.as_str(), ?by, "hook decided");
                    Ok(())
                }
                Ok(ResolveHook::Resuming(run_id)) => {
                    tracing::info!(%run_id, %plugin, %hook_id, decision = decision.as_str(), ?by, "hook decided");
                    submit_run_by_id(&store, &scheduler, &run_id, None).await;
                    Ok(())
                }
                Err(err) => {
                    tracing::error!(%err, hook_id = %hook_id, "store error in resolve_hook");
                    Err(ApiError::Internal)
                }
            }
        });

        handle.await.unwrap_or_else(|err| {
            tracing::error!(%err, "resolve_hook task failed");
            Err(ApiError::Internal)
        })
    }

    async fn read_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        after: Option<&str>,
        max_message_bytes: usize,
    ) -> Result<HookReadPage, ApiError> {
        self.hooks
            .read_hook(plugin, hook_id, after, max_message_bytes)
    }

    async fn upload_blob(
        &self,
        plugin: &str,
        mime_type: &str,
        data: Vec<u8>,
    ) -> Result<BlobMeta, ApiError> {
        match self
            .store
            .upload_blob(plugin, mime_type, data, Utc::now())
            .await
        {
            Ok(UploadBlob::Created(meta)) => {
                tracing::info!(
                    blob_id = %meta.blob_id,
                    %plugin,
                    mime_type = %meta.mime_type,
                    size = meta.size,
                    "blob uploaded"
                );
                Ok(meta)
            }
            Ok(UploadBlob::Overloaded) => {
                tracing::warn!(%plugin, "blob upload refused: unused blob limit reached");
                Err(ApiError::Overloaded)
            }
            Err(err) => {
                tracing::error!(%err, %plugin, "store error in upload_blob");
                Err(ApiError::Internal)
            }
        }
    }
}

fn resolve_tool_for_started(
    agent: &AgentSettings,
    specs: &[ToolSpec],
    wire_name: &str,
) -> Option<QualifiedTool> {
    if let Some(spec) = specs.iter().find(|s| s.wire_name == wire_name) {
        return Some(spec.tool.clone());
    }
    find_configured_tool(agent, wire_name).map(|(qt, _)| qt.clone())
}

fn millis(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn backoff_for(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(8);
    DB_BACKOFF_BASE
        .saturating_mul(1u32 << shift)
        .min(DB_BACKOFF_MAX)
}

/// Hands a stored run to the scheduler. Does not give up: nothing else would
/// pick the run up before the next start.
async fn submit_run_by_id(
    store: &Arc<dyn Store>,
    scheduler: &Arc<dyn Scheduler>,
    run_id: &RunId,
    cancel: Option<&CancellationToken>,
) {
    let mut attempt = 0;
    loop {
        match store.load_run(run_id).await {
            Ok(state) => {
                if !state.run.status.is_terminal() {
                    scheduler.submit(state.run);
                }
                return;
            }
            Err(StoreError::NotFound) => return,
            Err(err) => {
                attempt += 1;
                tracing::warn!(%err, run_id = %run_id, attempt, "failed to load run for submission");
                let delay = backoff_for(attempt);
                if let Some(token) = cancel {
                    tokio::select! {
                        _ = token.cancelled() => return,
                        _ = tokio::time::sleep(delay) => {}
                    }
                } else {
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }
}

const SETTINGS_CHANGED: &str = "the settings of this tool changed while the call was waiting";

/// Whether a frozen call would now send something else than a gate was shown.
fn settings_changed(call: &ToolCall, tool: &AgentToolSettings, bound: &JsonObject) -> bool {
    call.frozen_arguments.as_ref().is_some_and(|arguments| {
        call.frozen_bound.as_ref() != Some(bound)
            || arguments.keys().any(|key| tool.bind.contains_key(key))
    })
}
