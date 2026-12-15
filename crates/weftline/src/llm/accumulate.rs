//! Accumulates streamed SSE chunks into a [`ChatReply`].

use std::collections::HashMap;

use crate::llm::wire::{StreamChunk, ToolCallDelta};
use crate::ports::LlmError;
use crate::types::{ChatReply, ModelToolCall, Usage};

#[derive(Default)]
struct PendingCall {
    wire_index: Option<u32>,
    id: Option<String>,
    name: Option<String>,
    arguments: String,
}

#[derive(Default)]
struct ToolCallAccumulator {
    calls: Vec<PendingCall>,
    index_to_pos: HashMap<u32, usize>,
    id_to_pos: HashMap<String, usize>,
    last_pos: Option<usize>,
}

impl ToolCallAccumulator {
    fn push(&mut self, delta: &ToolCallDelta) {
        let index = delta.index;
        let id = delta.id.as_deref().filter(|s| !s.is_empty());
        let name = delta
            .function
            .as_ref()
            .and_then(|f| f.name.as_deref())
            .filter(|s| !s.is_empty());
        let args = delta
            .function
            .as_ref()
            .and_then(|f| f.arguments.as_deref())
            .filter(|s| !s.is_empty());

        // Step 1: locate candidate slot by index, else known id, else last call.
        let candidate = if let Some(idx) = index {
            self.index_to_pos.get(&idx).copied()
        } else if let Some(id_str) = id {
            if let Some(&pos) = self.id_to_pos.get(id_str) {
                Some(pos)
            } else {
                // Unknown id without index: attach to last call only if it has no id yet.
                self.last_pos.filter(|&lp| self.calls[lp].id.is_none())
            }
        } else {
            self.last_pos
        };

        // Step 2: decide whether to start a new call instead of reusing the candidate.
        let pos = match candidate {
            Some(pos) if !self.should_start_new(pos, index, id, name, args) => pos,
            _ => {
                let new_pos = self.calls.len();
                self.calls.push(PendingCall {
                    wire_index: index,
                    id: None,
                    name: None,
                    arguments: String::new(),
                });
                if let Some(idx) = index {
                    self.index_to_pos.insert(idx, new_pos);
                }
                new_pos
            }
        };

        // Step 3: merge fields into the chosen call.
        let call = &mut self.calls[pos];
        if call.id.is_none()
            && let Some(id_str) = id
        {
            call.id = Some(id_str.to_owned());
            self.id_to_pos.insert(id_str.to_owned(), pos);
        }
        if call.name.is_none()
            && let Some(name_str) = name
        {
            call.name = Some(name_str.to_owned());
        }
        if let Some(args_str) = args {
            // Avoid doubling when a gateway sends a final summary chunk repeating
            // the complete arguments.
            let is_dup_summary = args_str == call.arguments && is_complete_json(&call.arguments);
            if !is_dup_summary {
                call.arguments.push_str(args_str);
            }
        }
        self.last_pos = Some(pos);
    }

    fn should_start_new(
        &self,
        pos: usize,
        index: Option<u32>,
        id: Option<&str>,
        name: Option<&str>,
        args: Option<&str>,
    ) -> bool {
        let call = &self.calls[pos];

        // A different non-empty id on the candidate always starts a new call.
        if let (Some(existing_id), Some(new_id)) = (call.id.as_deref(), id)
            && existing_id != new_id
        {
            return true;
        }

        // A new non-empty name on a call that already has a different or complete
        // call starts a new one, unless it is a harmless repeat or duplicate summary.
        if let (Some(existing_name), Some(new_name)) = (call.name.as_deref(), name) {
            if existing_name != new_name {
                return true;
            }
            if is_complete_json(&call.arguments) {
                let is_dup_summary = args.is_some_and(|a| a == call.arguments);
                let is_harmless_repeat = args.is_none() && (index.is_some() || id.is_some());
                if !is_dup_summary && !is_harmless_repeat {
                    return true;
                }
            }
        }

        false
    }

    fn is_empty(&self) -> bool {
        self.calls.is_empty()
    }

    fn finalize(self, proper_finish: bool) -> Result<Vec<ModelToolCall>, LlmError> {
        let mut out = Vec::with_capacity(self.calls.len());
        for (pos, call) in self.calls.into_iter().enumerate() {
            let id = call
                .id
                .unwrap_or_else(|| format!("call_{}", call.wire_index.unwrap_or(pos as u32)));
            let name = call.name.unwrap_or_default();

            let arguments = if proper_finish {
                if call.arguments.trim().is_empty() {
                    "{}".to_owned()
                } else {
                    // With a proper finish, pass invalid JSON unchanged so the caller
                    // can tell the model.
                    call.arguments
                }
            } else {
                // Clean EOF with neither finish_reason nor [DONE]: never hand over
                // truncated arguments as complete.
                if !is_complete_json(&call.arguments) {
                    return Err(LlmError::Failed(format!(
                        "stream ended without finish_reason or [DONE] and tool call '{name}' has incomplete JSON arguments"
                    )));
                }
                call.arguments
            };

            out.push(ModelToolCall {
                id,
                name,
                arguments,
            });
        }
        Ok(out)
    }
}

fn is_complete_json(s: &str) -> bool {
    !s.trim().is_empty() && serde_json::from_str::<serde_json::Value>(s).is_ok()
}

#[derive(Default)]
pub(crate) struct StreamAccumulator {
    text: String,
    reasoning: String,
    tools: ToolCallAccumulator,
    usage: Option<Usage>,
    finish_reason: Option<String>,
    saw_done: bool,
    saw_output: bool,
}

impl StreamAccumulator {
    pub(crate) fn saw_output(&self) -> bool {
        self.saw_output
    }

    /// The server closed the stream before saying anything, not even that it
    /// was finished. That is a dropped request, not an empty answer.
    pub(crate) fn ended_without_anything(&self) -> bool {
        !self.saw_output && !self.saw_done && self.finish_reason.is_none()
    }

    pub(crate) fn mark_done(&mut self) {
        self.saw_done = true;
    }

    pub(crate) fn push_chunk(
        &mut self,
        chunk: StreamChunk,
        on_text: &(dyn Fn(&str) + Send + Sync),
    ) -> Result<(), LlmError> {
        if let Some(err) = chunk.error
            && !err.is_null()
        {
            return Err(LlmError::Failed(format!(
                "stream error: {}",
                crate::llm::wire::format_stream_error(&err)
            )));
        }

        if let Some(usage) = chunk.usage {
            self.usage = Some(Usage {
                prompt_tokens: usage.prompt_tokens,
                completion_tokens: usage.completion_tokens,
                cached_tokens: usage
                    .prompt_tokens_details
                    .and_then(|details| details.cached_tokens),
                reasoning_tokens: usage
                    .completion_tokens_details
                    .and_then(|details| details.reasoning_tokens),
            });
        }

        let Some(choices) = chunk.choices else {
            return Ok(());
        };

        // Pick choice 0 (or the first choice if index is omitted).
        let choice = choices
            .iter()
            .find(|c| c.index == Some(0))
            .or_else(|| choices.first());

        let Some(choice) = choice else {
            return Ok(());
        };

        if let Some(delta) = &choice.delta {
            if let Some(content) = delta.content.as_deref().filter(|s| !s.is_empty()) {
                self.saw_output = true;
                self.text.push_str(content);
                on_text(content);
            }

            // Prefer `reasoning_content` over `reasoning` if both are present so we
            // never double-count when a gateway aliases both fields.
            let reasoning_piece = delta
                .reasoning_content
                .as_deref()
                .filter(|s| !s.is_empty())
                .or_else(|| delta.reasoning.as_deref().filter(|s| !s.is_empty()));
            if let Some(piece) = reasoning_piece {
                self.saw_output = true;
                self.reasoning.push_str(piece);
            }

            if let Some(tool_calls) = &delta.tool_calls {
                for tc in tool_calls {
                    self.saw_output = true;
                    self.tools.push(tc);
                }
            }
        }

        if let Some(reason) = choice.finish_reason.as_deref().filter(|s| !s.is_empty()) {
            self.finish_reason = Some(reason.to_owned());
        }

        Ok(())
    }

    pub(crate) fn finalize(self) -> Result<ChatReply, LlmError> {
        if self.finish_reason.as_deref() == Some("length") && !self.tools.is_empty() {
            return Err(LlmError::Failed(
                "model output truncated (finish_reason=length) during tool calls".to_owned(),
            ));
        }

        let proper_finish = self.finish_reason.is_some() || self.saw_done;
        let calls = self.tools.finalize(proper_finish)?;

        Ok(ChatReply {
            text: (!self.text.is_empty()).then_some(self.text),
            reasoning: (!self.reasoning.is_empty()).then_some(self.reasoning),
            calls,
            usage: self.usage,
        })
    }
}
