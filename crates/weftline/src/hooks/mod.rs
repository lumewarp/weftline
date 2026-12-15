//! Implementation of [`crate::ports::HookRunner`].

mod read;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use serde::Deserialize;
use serde_json::Value;

use crate::ports::{
    ApiError, HookCallError, HookRunner, ModelBefore, ModelBeforeData, PluginLink, RunBefore,
    RunBeforeData, Store, StoreError, StoreResult, SuspendHook, ToolBefore, ToolBeforeData,
    to_value,
};
use crate::settings::{Bind, HookSettings, OnFailure, Settings};
use crate::types::{
    CallId, Context, HookCall, HookDecision, HookId, HookMode, HookPoint, HookReadEntry,
    HookReadPage, HookReply, HookSlot, HookState, Injections, JsonObject, MessageId,
    ModelBeforeReason, NamedText, PastRun, QualifiedTool, Run, RunState, SessionReplacement,
    Timestamp, ToolCall, Usage,
};

struct OpenHookRead {
    plugin: String,
    entries: Arc<Vec<HookReadEntry>>,
}

struct OpenHookReadGuard {
    open_reads: Arc<RwLock<HashMap<HookId, OpenHookRead>>>,
    hook_id: HookId,
}

impl Drop for OpenHookReadGuard {
    fn drop(&mut self) {
        self.open_reads
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.hook_id);
    }
}

/// Runs an agent's configured hooks for `run.before`, `model.before` and `tool.before`.
#[derive(Clone)]
pub struct Hooks {
    settings: Arc<Settings>,
    store: Arc<dyn Store>,
    link: Arc<dyn PluginLink>,
    open_reads: Arc<RwLock<HashMap<HookId, OpenHookRead>>>,
}

impl Hooks {
    pub fn new(settings: Arc<Settings>, store: Arc<dyn Store>, link: Arc<dyn PluginLink>) -> Self {
        Self {
            settings,
            store,
            link,
            open_reads: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn filter_context(&self, run_context: &Context, plugin: &str) -> Context {
        let allowed_extra = self.settings.plugins.get(plugin).map(|p| &p.context);
        run_context
            .iter()
            .filter(|(key, _)| {
                key.namespace() == plugin || allowed_extra.is_some_and(|set| set.contains(*key))
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    fn build_call(
        &self,
        hook_id: HookId,
        point: HookPoint,
        mode: HookMode,
        run: &Run,
        hook: &HookSettings,
        data: Value,
    ) -> HookCall {
        HookCall {
            hook_id,
            point,
            mode,
            agent: run.agent.clone(),
            run_id: run.id.clone(),
            session: run.session.to_string(),
            context: self.filter_context(&run.context, &hook.plugin),
            timeout_ms: u64::try_from(hook.timeout.as_millis()).unwrap_or(u64::MAX),
            data,
        }
    }

    async fn run_gates(
        &self,
        run: &Run,
        call_id: Option<&CallId>,
        point: HookPoint,
        gates: &[&HookSettings],
        data: &Value,
    ) -> StoreResult<GateOutcome> {
        for hook in gates {
            match self.run_gate(run, call_id, point, hook, data).await? {
                GateOutcome::Continue => {}
                other => return Ok(other),
            }
        }
        Ok(GateOutcome::Continue)
    }

    async fn run_gate(
        &self,
        run: &Run,
        call_id: Option<&CallId>,
        point: HookPoint,
        hook: &HookSettings,
        data: &Value,
    ) -> StoreResult<GateOutcome> {
        let slot = HookSlot {
            run_id: run.id.clone(),
            call_id: call_id.cloned(),
            turn_number: None,
            reason: None,
            plugin: hook.plugin.clone(),
            point,
            mode: HookMode::Gate,
        };
        let record = self.store.open_hook(&slot).await?;

        match record.state {
            HookState::Resolved(decision) => Ok(decision_to_gate_outcome(decision)),
            HookState::Suspended { .. } => Ok(GateOutcome::Suspended),
            HookState::Calling => {
                let call = self.build_call(
                    record.id.clone(),
                    point,
                    HookMode::Gate,
                    run,
                    hook,
                    data.clone(),
                );
                match self.link.call_hook(&hook.plugin, call, hook.timeout).await {
                    Ok(HookReply::Continue) => {
                        let decision = self
                            .store
                            .settle_hook(&record.id, &HookDecision::Continue)
                            .await?;
                        Ok(decision_to_gate_outcome(decision))
                    }
                    Ok(HookReply::Block { reason }) => {
                        tracing::info!(
                            plugin = %hook.plugin,
                            point = ?point,
                            hook_id = %record.id,
                            "blocked by hook"
                        );
                        let decision = self
                            .store
                            .settle_hook(&record.id, &HookDecision::Block { reason })
                            .await?;
                        Ok(decision_to_gate_outcome(decision))
                    }
                    Ok(HookReply::Suspend { expires_at }) => {
                        if is_valid_expiry(expires_at, Utc::now(), self.settings.server.max_suspend)
                        {
                            match self.store.suspend_hook(&record.id, expires_at).await? {
                                SuspendHook::Suspended => {
                                    tracing::info!(
                                        plugin = %hook.plugin,
                                        point = ?point,
                                        hook_id = %record.id,
                                        %expires_at,
                                        "run suspended until the plugin decides"
                                    );
                                    Ok(GateOutcome::Suspended)
                                }
                                SuspendHook::AlreadyResolved(decision) => {
                                    Ok(decision_to_gate_outcome(decision))
                                }
                            }
                        } else {
                            self.settle_gate_failure(&record.id, hook, FailureKind::InvalidExpiry)
                                .await
                        }
                    }
                    Ok(HookReply::Modify { .. }) => {
                        self.settle_gate_failure(&record.id, hook, FailureKind::UnexpectedAction)
                            .await
                    }
                    Err(HookCallError::Timeout) => {
                        self.settle_gate_failure(&record.id, hook, FailureKind::Timeout)
                            .await
                    }
                    Err(HookCallError::Invalid(_)) => {
                        self.settle_gate_failure(&record.id, hook, FailureKind::InvalidReply)
                            .await
                    }
                }
            }
        }
    }

    async fn settle_gate_failure(
        &self,
        hook_id: &HookId,
        hook: &HookSettings,
        kind: FailureKind,
    ) -> StoreResult<GateOutcome> {
        tracing::warn!(
            plugin = %hook.plugin,
            point = ?hook.point,
            mode = ?hook.mode,
            hook_id = %hook_id,
            failure = kind.as_str(),
            on_failure = ?hook.on_failure,
            "gate hook failed",
        );
        let proposed = match hook.on_failure {
            OnFailure::Continue => HookDecision::Continue,
            OnFailure::Block => HookDecision::Block {
                reason: failure_reason(&hook.plugin, kind),
            },
        };
        let decision = self.store.settle_hook(hook_id, &proposed).await?;
        Ok(decision_to_gate_outcome(decision))
    }
}

#[async_trait]
impl HookRunner for Hooks {
    async fn run_before(&self, state: &RunState) -> StoreResult<RunBefore> {
        if state.before_done {
            return Ok(RunBefore::Proceed(
                state.injections.clone().unwrap_or_default(),
            ));
        }

        let agent = self
            .settings
            .agents
            .get(&state.run.agent)
            .ok_or(StoreError::NotFound)?;

        let mutates: Vec<&HookSettings> = agent
            .hooks
            .iter()
            .filter(|h| h.point == HookPoint::RunBefore && h.mode == HookMode::Mutate)
            .collect();
        let gates: Vec<&HookSettings> = agent
            .hooks
            .iter()
            .filter(|h| h.point == HookPoint::RunBefore && h.mode == HookMode::Gate)
            .collect();

        let injections = if let Some(stored) = &state.injections {
            stored.clone()
        } else {
            let mut acc = Injections::default();
            for hook in &mutates {
                let slot = HookSlot {
                    run_id: state.run.id.clone(),
                    call_id: None,
                    turn_number: None,
                    reason: None,
                    plugin: hook.plugin.clone(),
                    point: HookPoint::RunBefore,
                    mode: HookMode::Mutate,
                };
                let record = self.store.open_hook(&slot).await?;
                let data = to_value(&RunBeforeData {
                    input: &state.run.input,
                    added: None,
                });
                let call = self.build_call(
                    record.id.clone(),
                    HookPoint::RunBefore,
                    HookMode::Mutate,
                    &state.run,
                    hook,
                    data,
                );
                let failure = match self.link.call_hook(&hook.plugin, call, hook.timeout).await {
                    Ok(HookReply::Continue) => None,
                    Ok(HookReply::Modify { data }) => {
                        apply_run_before_modify(data, hook.max_added_bytes, &mut acc).err()
                    }
                    Ok(HookReply::Block { .. } | HookReply::Suspend { .. }) => {
                        Some(FailureKind::UnexpectedAction)
                    }
                    Err(HookCallError::Timeout) => Some(FailureKind::Timeout),
                    Err(HookCallError::Invalid(_)) => Some(FailureKind::InvalidReply),
                };

                if let Some(kind) = failure {
                    tracing::warn!(
                        plugin = %hook.plugin,
                        point = ?hook.point,
                        mode = ?hook.mode,
                        hook_id = %record.id,
                        failure = kind.as_str(),
                        on_failure = ?hook.on_failure,
                        "mutate hook failed",
                    );
                    if hook.on_failure == OnFailure::Block {
                        // Not frozen: after a crash before the block is stored,
                        // frozen values would skip this hook and let the run through.
                        return Ok(RunBefore::Blocked {
                            reason: failure_reason(&hook.plugin, kind),
                        });
                    }
                }
            }

            self.store.freeze_injections(&state.run.id, &acc).await?;
            acc
        };

        let gate_data = to_value(&RunBeforeData {
            input: &state.run.input,
            added: Some(&injections),
        });
        match self
            .run_gates(&state.run, None, HookPoint::RunBefore, &gates, &gate_data)
            .await?
        {
            GateOutcome::Continue => {
                self.store.finish_before(&state.run.id).await?;
                Ok(RunBefore::Proceed(injections))
            }
            GateOutcome::Blocked(reason) => Ok(RunBefore::Blocked { reason }),
            GateOutcome::Suspended => Ok(RunBefore::Suspended),
        }
    }

    async fn model_before(
        &self,
        state: &RunState,
        turn_number: u32,
        reason: ModelBeforeReason,
        history: &[PastRun],
        usage: Option<Usage>,
    ) -> StoreResult<ModelBefore> {
        let agent = self
            .settings
            .agents
            .get(&state.run.agent)
            .ok_or(StoreError::NotFound)?;

        let mutates: Vec<&HookSettings> = agent
            .hooks
            .iter()
            .filter(|h| h.point == HookPoint::ModelBefore && h.mode == HookMode::Mutate)
            .collect();

        let mut current_replacement = self.store.session_replacement(&state.run.session).await?;
        let mut replaced_any = false;

        for hook in &mutates {
            let slot = HookSlot {
                run_id: state.run.id.clone(),
                call_id: None,
                turn_number: Some(turn_number),
                reason: Some(reason),
                plugin: hook.plugin.clone(),
                point: HookPoint::ModelBefore,
                mode: HookMode::Mutate,
            };
            let record = self.store.open_hook(&slot).await?;
            if matches!(record.state, HookState::Resolved(_)) {
                continue;
            }

            let snapshot = read::build_conversation_snapshot(
                history,
                state,
                current_replacement.as_ref(),
                agent,
            );
            let data = to_value(&ModelBeforeData {
                turn: turn_number,
                reason,
                usage,
                conversation: &snapshot.conversation,
            });
            let call = self.build_call(
                record.id.clone(),
                HookPoint::ModelBefore,
                HookMode::Mutate,
                &state.run,
                hook,
                data,
            );

            // Expose the exact conversation snapshot to `hook.read` only while
            // this call is open and unanswered. Dropping the guard revokes access
            // on answer, timeout, or run cancellation.
            self.open_reads
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(
                    record.id.clone(),
                    OpenHookRead {
                        plugin: hook.plugin.clone(),
                        entries: Arc::new(snapshot.entries),
                    },
                );
            let read_guard = OpenHookReadGuard {
                open_reads: Arc::clone(&self.open_reads),
                hook_id: record.id.clone(),
            };

            let reply = self.link.call_hook(&hook.plugin, call, hook.timeout).await;
            drop(read_guard);

            enum Outcome {
                Continue,
                Replace(SessionReplacement),
                Failed(FailureKind),
            }

            let outcome = match reply {
                Ok(HookReply::Continue) => Outcome::Continue,
                Ok(HookReply::Modify { data }) => {
                    match parse_model_before_modify(data, &snapshot.targets, hook.max_added_bytes) {
                        Ok(rep) => Outcome::Replace(rep),
                        Err(kind) => Outcome::Failed(kind),
                    }
                }
                Ok(HookReply::Block { .. } | HookReply::Suspend { .. }) => {
                    Outcome::Failed(FailureKind::UnexpectedAction)
                }
                Err(HookCallError::Timeout) => Outcome::Failed(FailureKind::Timeout),
                Err(HookCallError::Invalid(_)) => Outcome::Failed(FailureKind::InvalidReply),
            };

            match outcome {
                Outcome::Continue => {
                    self.store.finish_model_before(&record.id, None).await?;
                }
                Outcome::Replace(rep) => {
                    self.store
                        .finish_model_before(&record.id, Some(&rep))
                        .await?;
                    current_replacement = Some(rep);
                    replaced_any = true;
                }
                Outcome::Failed(kind) => {
                    tracing::warn!(
                        plugin = %hook.plugin,
                        point = ?hook.point,
                        mode = ?hook.mode,
                        hook_id = %record.id,
                        failure = kind.as_str(),
                        on_failure = ?hook.on_failure,
                        "mutate hook failed",
                    );
                    if hook.on_failure == OnFailure::Block {
                        // Do not mark answered: after a crash before the block is stored,
                        // an answered mark would skip this hook and let the run through.
                        return Ok(ModelBefore::Blocked {
                            reason: failure_reason(&hook.plugin, kind),
                        });
                    }
                    self.store.finish_model_before(&record.id, None).await?;
                }
            }
        }

        Ok(ModelBefore::Proceed {
            replacement: current_replacement,
            replaced_any,
        })
    }

    fn read_hook(
        &self,
        plugin: &str,
        hook_id: &HookId,
        after: Option<&str>,
        max_message_bytes: usize,
    ) -> Result<HookReadPage, ApiError> {
        let entries = {
            let guard = self
                .open_reads
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(open) = guard.get(hook_id) else {
                return Err(ApiError::NotFound);
            };
            if open.plugin != plugin {
                return Err(ApiError::NotFound);
            }
            Arc::clone(&open.entries)
        };
        read::paginate_entries(&entries, after, max_message_bytes)
    }

    async fn tool_before(
        &self,
        run: &Run,
        call: &ToolCall,
        tool: &QualifiedTool,
        arguments: JsonObject,
        bound: &JsonObject,
    ) -> StoreResult<ToolBefore> {
        let agent = self
            .settings
            .agents
            .get(&run.agent)
            .ok_or(StoreError::NotFound)?;

        let matches_tool = |h: &&HookSettings| {
            h.point == HookPoint::ToolBefore
                && h.match_tools.as_ref().is_none_or(|set| set.contains(tool))
        };
        let mutates: Vec<&HookSettings> = agent
            .hooks
            .iter()
            .filter(matches_tool)
            .filter(|h| h.mode == HookMode::Mutate)
            .collect();
        let gates: Vec<&HookSettings> = agent
            .hooks
            .iter()
            .filter(matches_tool)
            .filter(|h| h.mode == HookMode::Gate)
            .collect();

        let bind = agent.tools.get(tool).map(|t| &t.bind);
        let tool_name = tool.to_string();

        let frozen = if let Some(stored) = &call.frozen_arguments {
            stored.clone()
        } else {
            let mut current = arguments;
            for hook in &mutates {
                let slot = HookSlot {
                    run_id: run.id.clone(),
                    call_id: Some(call.id.clone()),
                    turn_number: None,
                    reason: None,
                    plugin: hook.plugin.clone(),
                    point: HookPoint::ToolBefore,
                    mode: HookMode::Mutate,
                };
                let record = self.store.open_hook(&slot).await?;
                let data = to_value(&ToolBeforeData {
                    tool: tool_name.clone(),
                    arguments: &current,
                    bound,
                });
                let hook_call = self.build_call(
                    record.id.clone(),
                    HookPoint::ToolBefore,
                    HookMode::Mutate,
                    run,
                    hook,
                    data,
                );
                let failure = match self
                    .link
                    .call_hook(&hook.plugin, hook_call, hook.timeout)
                    .await
                {
                    Ok(HookReply::Continue) => None,
                    Ok(HookReply::Modify { data }) => {
                        match apply_tool_before_modify(data, bind, bound) {
                            Ok(new_args) => {
                                current = new_args;
                                None
                            }
                            Err(kind) => Some(kind),
                        }
                    }
                    Ok(HookReply::Block { .. } | HookReply::Suspend { .. }) => {
                        Some(FailureKind::UnexpectedAction)
                    }
                    Err(HookCallError::Timeout) => Some(FailureKind::Timeout),
                    Err(HookCallError::Invalid(_)) => Some(FailureKind::InvalidReply),
                };

                if let Some(kind) = failure {
                    tracing::warn!(
                        plugin = %hook.plugin,
                        point = ?hook.point,
                        mode = ?hook.mode,
                        hook_id = %record.id,
                        failure = kind.as_str(),
                        on_failure = ?hook.on_failure,
                        "mutate hook failed",
                    );
                    if hook.on_failure == OnFailure::Block {
                        // Not frozen: after a crash before the block is stored,
                        // frozen values would skip this hook and let the call through.
                        return Ok(ToolBefore::Blocked {
                            reason: failure_reason(&hook.plugin, kind),
                        });
                    }
                }
            }

            self.store
                .freeze_arguments(&call.id, &current, bound)
                .await?
        };

        let gate_data = to_value(&ToolBeforeData {
            tool: tool_name,
            arguments: &frozen,
            bound,
        });
        match self
            .run_gates(
                run,
                Some(&call.id),
                HookPoint::ToolBefore,
                &gates,
                &gate_data,
            )
            .await?
        {
            GateOutcome::Continue => Ok(ToolBefore::Proceed(frozen)),
            GateOutcome::Blocked(reason) => Ok(ToolBefore::Blocked { reason }),
            GateOutcome::Suspended => Ok(ToolBefore::Suspended),
        }
    }
}

enum GateOutcome {
    Continue,
    Blocked(String),
    Suspended,
}

fn decision_to_gate_outcome(decision: HookDecision) -> GateOutcome {
    match decision {
        HookDecision::Continue => GateOutcome::Continue,
        HookDecision::Block { reason } => GateOutcome::Blocked(reason),
    }
}

#[derive(Clone, Copy, Debug)]
enum FailureKind {
    Timeout,
    InvalidReply,
    UnexpectedAction,
    InvalidData,
    BoundParameter,
    SizeLimitExceeded,
    InvalidExpiry,
}

impl FailureKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::InvalidReply => "invalid reply",
            Self::UnexpectedAction => "unexpected action",
            Self::InvalidData => "invalid data",
            Self::BoundParameter => "bound parameter modification",
            Self::SizeLimitExceeded => "size limit exceeded",
            Self::InvalidExpiry => "invalid suspend expiry",
        }
    }
}

fn failure_reason(plugin: &str, kind: FailureKind) -> String {
    format!("hook plugin '{plugin}' failed: {}", kind.as_str())
}

fn is_valid_expiry(expires_at: Timestamp, now: Timestamp, max_suspend: Duration) -> bool {
    if expires_at <= now {
        return false;
    }
    match chrono::Duration::from_std(max_suspend) {
        Ok(max_delta) => match now.checked_add_signed(max_delta) {
            Some(latest) => expires_at <= latest,
            None => true,
        },
        Err(_) => true,
    }
}

#[derive(Deserialize)]
struct RunBeforeModify {
    #[serde(default)]
    instructions: Vec<NamedText>,
    #[serde(default)]
    background: Vec<NamedText>,
}

fn apply_run_before_modify(
    data: Value,
    max_added_bytes: usize,
    injections: &mut Injections,
) -> Result<(), FailureKind> {
    if !data.is_object() {
        return Err(FailureKind::InvalidData);
    }
    let parsed: RunBeforeModify =
        serde_json::from_value(data).map_err(|_| FailureKind::InvalidData)?;
    let added_bytes = parsed
        .instructions
        .iter()
        .chain(parsed.background.iter())
        .map(|item| item.name.len().saturating_add(item.text.len()))
        .fold(0usize, usize::saturating_add);
    if added_bytes > max_added_bytes {
        return Err(FailureKind::SizeLimitExceeded);
    }
    injections.instructions.extend(parsed.instructions);
    injections.background.extend(parsed.background);
    Ok(())
}

fn apply_tool_before_modify(
    data: Value,
    bind: Option<&BTreeMap<String, Bind>>,
    bound: &JsonObject,
) -> Result<JsonObject, FailureKind> {
    let Value::Object(mut obj) = data else {
        return Err(FailureKind::InvalidData);
    };
    let Some(Value::Object(new_args)) = obj.remove("arguments") else {
        return Err(FailureKind::InvalidData);
    };
    for key in new_args.keys() {
        if bind.is_some_and(|b| b.contains_key(key)) || bound.contains_key(key) {
            return Err(FailureKind::BoundParameter);
        }
    }
    Ok(new_args)
}

#[derive(Deserialize)]
struct ModelBeforeModify {
    replace_through: String,
    text: String,
}

fn parse_model_before_modify(
    data: Value,
    targets: &HashMap<String, (i64, u32)>,
    max_added_bytes: usize,
) -> Result<SessionReplacement, FailureKind> {
    if !data.is_object() {
        return Err(FailureKind::InvalidData);
    }
    let parsed: ModelBeforeModify =
        serde_json::from_value(data).map_err(|_| FailureKind::InvalidData)?;
    let Some(&(through_run_seq, through_turn_number)) = targets.get(&parsed.replace_through) else {
        return Err(FailureKind::InvalidData);
    };
    if parsed.text.len() > max_added_bytes {
        return Err(FailureKind::SizeLimitExceeded);
    }
    Ok(SessionReplacement {
        through_message_id: MessageId(parsed.replace_through),
        through_run_seq,
        through_turn_number,
        text: parsed.text,
    })
}
