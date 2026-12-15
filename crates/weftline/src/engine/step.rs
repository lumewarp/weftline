//! Pure state-transition logic for the agent loop.
//!
//! Because core can be killed between any two statements, the next action is
//! derived solely from [`RunState`] and [`Settings`] without relying on
//! in-memory loop state.

use crate::ports::RunExit;
use crate::settings::{AgentSettings, AgentToolSettings, Settings};
use crate::types::{FailureCode, QualifiedTool, RunError, RunState, RunStatus, ToolCallStatus};

/// The next action the engine should take for a run, derived purely from its
/// durable [`RunState`] and current [`Settings`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NextStep {
    /// The run needs no further work from the executor right now.
    Exit(RunExit),
    /// Transition `queued` or `resuming` to `running`.
    BeginRun,
    /// Transition `cancelling` to `cancelled`.
    FinishCancel,
    /// Run `run.before` hooks (mutate + freeze + gate).
    RunBefore,
    /// Resume an interrupted `started` tool call (replay if safe, else `Unknown`).
    ResumeStartedCall {
        turn_index: usize,
        call_index: usize,
    },
    /// Process a `pending` tool call (validate, bind, `tool.before`, execute).
    HandlePendingCall {
        turn_index: usize,
        call_index: usize,
    },
    /// Call the LLM for `turn_number` (1-based).
    CallLlm { turn_number: u32 },
    /// Complete the run (the last turn had no tool calls).
    CompleteRun,
    /// Fail the run with the given error.
    Fail(RunError),
}

/// Pure decision function: given the authoritative [`RunState`] loaded from
/// the store and the current [`Settings`], returns what the engine must do next.
pub(crate) fn next_step(state: &RunState, settings: &Settings) -> NextStep {
    match state.run.status {
        RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled => {
            return NextStep::Exit(RunExit::Finished);
        }
        RunStatus::Suspended => {
            return NextStep::Exit(RunExit::Suspended);
        }
        RunStatus::Cancelling => {
            return NextStep::FinishCancel;
        }
        RunStatus::Queued | RunStatus::Resuming => {
            return NextStep::BeginRun;
        }
        RunStatus::Running => {}
    }

    let Some(agent) = settings.agents.get(&state.run.agent) else {
        return NextStep::Fail(RunError {
            code: FailureCode::Internal,
            message: format!("agent '{}' is no longer configured", state.run.agent),
        });
    };

    if !settings.models.contains_key(&agent.model) {
        return NextStep::Fail(RunError {
            code: FailureCode::Internal,
            message: format!(
                "model '{}' for agent '{}' is no longer configured",
                agent.model, state.run.agent
            ),
        });
    }

    if !state.before_done {
        return NextStep::RunBefore;
    }

    match state.turns.last() {
        None => {
            if agent.max_turns == 0 {
                NextStep::Fail(RunError {
                    code: FailureCode::MaxTurns,
                    message: "exceeded maximum turns (0)".to_owned(),
                })
            } else {
                NextStep::CallLlm { turn_number: 1 }
            }
        }
        Some(last_turn) => {
            if last_turn.calls.is_empty() {
                let has_unanswered_steered = state
                    .steered
                    .iter()
                    .any(|m| m.delivered_turn.is_none_or(|turn| turn > last_turn.number));
                if !has_unanswered_steered {
                    return NextStep::CompleteRun;
                }
                let next_turn = last_turn.number.saturating_add(1);
                return if next_turn > agent.max_turns {
                    NextStep::Fail(RunError {
                        code: FailureCode::MaxTurns,
                        message: format!("exceeded maximum turns ({})", agent.max_turns),
                    })
                } else {
                    NextStep::CallLlm {
                        turn_number: next_turn,
                    }
                };
            }

            let turn_index = state.turns.len() - 1;
            if let Some((call_index, call)) = last_turn
                .calls
                .iter()
                .enumerate()
                .find(|(_, c)| c.status != ToolCallStatus::Done)
            {
                if last_turn.number >= agent.max_turns {
                    return NextStep::Fail(RunError {
                        code: FailureCode::MaxTurns,
                        message: format!("exceeded maximum turns ({})", agent.max_turns),
                    });
                }

                return match call.status {
                    ToolCallStatus::Started => NextStep::ResumeStartedCall {
                        turn_index,
                        call_index,
                    },
                    ToolCallStatus::Pending => NextStep::HandlePendingCall {
                        turn_index,
                        call_index,
                    },
                    ToolCallStatus::Done => unreachable!("filtered out above"),
                };
            }

            let next_turn = last_turn.number.saturating_add(1);
            if next_turn > agent.max_turns {
                NextStep::Fail(RunError {
                    code: FailureCode::MaxTurns,
                    message: format!("exceeded maximum turns ({})", agent.max_turns),
                })
            } else {
                NextStep::CallLlm {
                    turn_number: next_turn,
                }
            }
        }
    }
}

/// Finds a configured tool on `agent` whose standard wire name (`server__tool`)
/// matches `wire_name`.
pub(crate) fn find_configured_tool<'a>(
    agent: &'a AgentSettings,
    wire_name: &str,
) -> Option<(&'a QualifiedTool, &'a AgentToolSettings)> {
    agent
        .tools
        .iter()
        .find(|(qt, _)| format!("{}__{}", qt.server, qt.tool) == wire_name)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::time::Duration;

    use super::*;
    use crate::settings::{LimitSettings, ModelSettings, Replay, ServerSettings};
    use crate::types::{
        CallId, InputPart, MessageId, Run, RunId, SessionKey, ToolCall, ToolOutcome, ToolResult,
        Turn,
    };

    fn test_settings(max_turns: u32) -> Settings {
        let mut models = BTreeMap::new();
        models.insert(
            "main".to_owned(),
            ModelSettings {
                base_url: "http://127.0.0.1:1/v1".to_owned(),
                api_key: None,
                model: "gpt-test".to_owned(),
                echo_reasoning: false,
                vision: false,
                idle_timeout: Duration::from_secs(10),
                total_timeout: Duration::from_secs(60),
                max_retries: 0,
            },
        );
        let mut tools = BTreeMap::new();
        tools.insert(
            QualifiedTool {
                server: "music".to_owned(),
                tool: "play".to_owned(),
            },
            AgentToolSettings {
                replay: Replay::Unsafe,
                bind: BTreeMap::new(),
                timeout: None,
            },
        );
        let mut agents = BTreeMap::new();
        agents.insert(
            "bot".to_owned(),
            AgentSettings {
                model: "main".to_owned(),
                prompt: "You are helpful.".to_owned(),
                max_turns,
                history_runs: 10,
                max_tool_result_bytes: 1024,
                tools,
                hooks: Vec::new(),
            },
        );
        Settings {
            server: ServerSettings {
                listen: "127.0.0.1:0".to_owned(),
                database: PathBuf::from(":memory:"),
                cancel_grace: Duration::from_secs(1),
                max_suspend: Duration::from_secs(60),
                max_message_bytes: 1024 * 1024,
            },
            models,
            plugins: BTreeMap::new(),
            tools: BTreeMap::new(),
            agents,
            limits: LimitSettings {
                llm_concurrency: 4,
                llm_reserve: BTreeMap::new(),
                queue_max: 10,
                per_context: Vec::new(),
                tool_concurrency: BTreeMap::new(),
            },
        }
    }

    fn base_state(status: RunStatus) -> RunState {
        RunState {
            run: Run {
                id: RunId("run_1".to_owned()),
                seq: 1,
                agent: "bot".to_owned(),
                session: SessionKey {
                    plugin: "discord".to_owned(),
                    name: "s1".to_owned(),
                },
                input: vec![InputPart::Text {
                    text: "hi".to_owned(),
                }],
                context: BTreeMap::new(),
                status,
            },
            injections: None,
            before_done: false,
            turns: Vec::new(),
            steered: Vec::new(),
        }
    }

    fn make_call(id: &str, status: ToolCallStatus) -> ToolCall {
        ToolCall {
            id: CallId(id.to_owned()),
            wire_name: "music__play".to_owned(),
            raw_arguments: "{}".to_owned(),
            status,
            frozen_arguments: None,
            frozen_bound: None,
            replay_safe: false,
            result: (status == ToolCallStatus::Done)
                .then(|| ToolResult::text(ToolOutcome::Ok, "ok")),
        }
    }

    #[test]
    fn status_transitions() {
        let settings = test_settings(5);
        assert_eq!(
            next_step(&base_state(RunStatus::Queued), &settings),
            NextStep::BeginRun
        );
        assert_eq!(
            next_step(&base_state(RunStatus::Resuming), &settings),
            NextStep::BeginRun
        );
        assert_eq!(
            next_step(&base_state(RunStatus::Cancelling), &settings),
            NextStep::FinishCancel
        );
        assert_eq!(
            next_step(&base_state(RunStatus::Suspended), &settings),
            NextStep::Exit(RunExit::Suspended)
        );
        for terminal in [
            RunStatus::Completed,
            RunStatus::Failed,
            RunStatus::Cancelled,
        ] {
            assert_eq!(
                next_step(&base_state(terminal), &settings),
                NextStep::Exit(RunExit::Finished)
            );
        }
    }

    #[test]
    fn missing_agent_or_model_fails_after_running() {
        let mut settings = test_settings(5);
        let mut state = base_state(RunStatus::Queued);
        state.run.agent = "gone".to_owned();
        // Queued still begins first so fail_run can transition from Running.
        assert_eq!(next_step(&state, &settings), NextStep::BeginRun);

        state.run.status = RunStatus::Running;
        match next_step(&state, &settings) {
            NextStep::Fail(err) => {
                assert_eq!(err.code, FailureCode::Internal);
                assert!(err.message.contains("gone"));
            }
            other => panic!("expected Fail, got {other:?}"),
        }

        state.run.agent = "bot".to_owned();
        settings.models.clear();
        match next_step(&state, &settings) {
            NextStep::Fail(err) => {
                assert_eq!(err.code, FailureCode::Internal);
                assert!(err.message.contains("main"));
            }
            other => panic!("expected Fail, got {other:?}"),
        }
    }

    #[test]
    fn running_progression_through_hooks_llm_tools_and_completion() {
        let settings = test_settings(3);
        let mut state = base_state(RunStatus::Running);
        assert_eq!(next_step(&state, &settings), NextStep::RunBefore);

        state.before_done = true;
        assert_eq!(
            next_step(&state, &settings),
            NextStep::CallLlm { turn_number: 1 }
        );

        // Turn 1 with two calls: first Started, second Pending.
        state.turns.push(Turn {
            number: 1,
            message_id: MessageId("msg_1".to_owned()),
            text: None,
            reasoning: None,
            calls: vec![
                make_call("call_1", ToolCallStatus::Started),
                make_call("call_2", ToolCallStatus::Pending),
            ],
            usage: None,
        });
        assert_eq!(
            next_step(&state, &settings),
            NextStep::ResumeStartedCall {
                turn_index: 0,
                call_index: 0,
            }
        );

        // First done, second still pending.
        state.turns[0].calls[0] = make_call("call_1", ToolCallStatus::Done);
        assert_eq!(
            next_step(&state, &settings),
            NextStep::HandlePendingCall {
                turn_index: 0,
                call_index: 1,
            }
        );

        // Both done -> turn 2 LLM call.
        state.turns[0].calls[1] = make_call("call_2", ToolCallStatus::Done);
        assert_eq!(
            next_step(&state, &settings),
            NextStep::CallLlm { turn_number: 2 }
        );

        // Turn 2 has text only -> CompleteRun.
        state.turns.push(Turn {
            number: 2,
            message_id: MessageId("msg_2".to_owned()),
            text: Some("done".to_owned()),
            reasoning: None,
            calls: Vec::new(),
            usage: None,
        });
        assert_eq!(next_step(&state, &settings), NextStep::CompleteRun);
    }

    #[test]
    fn max_turns_blocks_unfinished_calls_on_limit_turn() {
        let settings = test_settings(2);
        let mut state = base_state(RunStatus::Running);
        state.before_done = true;
        state.turns.push(Turn {
            number: 2,
            message_id: MessageId("msg_2".to_owned()),
            text: None,
            reasoning: None,
            calls: vec![make_call("call_1", ToolCallStatus::Pending)],
            usage: None,
        });
        match next_step(&state, &settings) {
            NextStep::Fail(err) => assert_eq!(err.code, FailureCode::MaxTurns),
            other => panic!("expected MaxTurns fail, got {other:?}"),
        }

        // If the limit turn has NO calls, it completes normally.
        state.turns[0].calls.clear();
        assert_eq!(next_step(&state, &settings), NextStep::CompleteRun);
    }

    #[test]
    fn find_configured_tool_matches_wire_name() {
        let settings = test_settings(5);
        let agent = &settings.agents["bot"];
        let found = find_configured_tool(agent, "music__play");
        assert!(found.is_some());
        assert_eq!(found.unwrap().0.to_string(), "music.play");
        assert!(find_configured_tool(agent, "music__stop").is_none());
    }
}
