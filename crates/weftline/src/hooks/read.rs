//! Conversation snapshot and paging for `model.before` and `hook.read`.

use std::collections::HashMap;
use std::io;

use serde::Serialize;

use crate::ports::ApiError;
use crate::settings::AgentSettings;
use crate::types::{
    ConversationReplySummary, HookReadEntry, HookReadPage, HookReadToolCall, InputPart, PastRun,
    RunState, SessionReplacement, ToolOutcome, Turn,
};

pub(crate) struct ConversationSnapshot {
    pub conversation: Vec<ConversationReplySummary>,
    pub targets: HashMap<String, (i64, u32)>,
    pub entries: Vec<HookReadEntry>,
}

pub(crate) fn is_turn_replaced(
    run_seq: i64,
    turn_number: u32,
    replacement: Option<&SessionReplacement>,
) -> bool {
    replacement
        .is_some_and(|rep| (run_seq, turn_number) <= (rep.through_run_seq, rep.through_turn_number))
}

fn format_input_parts(parts: &[InputPart]) -> String {
    parts
        .iter()
        .map(|part| match part {
            InputPart::Text { text } => text.as_str(),
            InputPart::Image { .. } => "[image]",
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Counts only text bytes in an input (images do not count toward `bytes`).
fn input_text_bytes(parts: &[InputPart]) -> usize {
    let mut total = 0usize;
    let mut text_count = 0usize;
    for part in parts {
        if let InputPart::Text { text } = part {
            if text_count > 0 {
                total = total.saturating_add(1);
            }
            total = total.saturating_add(text.len());
            text_count += 1;
        }
    }
    total
}

fn resolve_tool_name(agent: &AgentSettings, wire_name: &str) -> String {
    agent
        .tools
        .keys()
        .find(|tool| format!("{}__{}", tool.server, tool.tool) == wire_name)
        .map_or_else(|| wire_name.to_owned(), ToString::to_string)
}

fn turn_text_bytes(input_len_for_turn_1: usize, steered_bytes: usize, turn: &Turn) -> usize {
    let mut bytes = if turn.number == 1 {
        input_len_for_turn_1
    } else {
        0
    };
    bytes = bytes.saturating_add(steered_bytes);
    if let Some(text) = &turn.text {
        bytes = bytes.saturating_add(text.len());
    }
    for call in &turn.calls {
        bytes = bytes.saturating_add(call.raw_arguments.len());
        if let Some(result) = &call.result {
            bytes = bytes.saturating_add(result.text.len());
        }
    }
    bytes
}

fn push_turn_entries(
    entries: &mut Vec<HookReadEntry>,
    run_id: &crate::types::RunId,
    turn: &Turn,
    agent: &AgentSettings,
) {
    let tool_calls = turn
        .calls
        .iter()
        .map(|call| HookReadToolCall {
            call_id: call.id.clone(),
            tool: resolve_tool_name(agent, &call.wire_name),
            arguments: call.raw_arguments.clone(),
        })
        .collect();
    entries.push(HookReadEntry::Reply {
        run_id: run_id.clone(),
        message_id: turn.message_id.clone(),
        text: turn.text.clone().unwrap_or_default(),
        tool_calls,
        truncated: None,
    });
    for call in &turn.calls {
        let (outcome, text) = match &call.result {
            Some(result) => (result.outcome, result.text.clone()),
            None => (ToolOutcome::Cancelled, "cancelled".to_owned()),
        };
        entries.push(HookReadEntry::ToolResult {
            run_id: run_id.clone(),
            message_id: turn.message_id.clone(),
            call_id: call.id.clone(),
            outcome,
            text,
            truncated: None,
        });
    }
}

pub(crate) fn build_conversation_snapshot(
    history: &[PastRun],
    state: &RunState,
    replacement: Option<&SessionReplacement>,
    agent: &AgentSettings,
) -> ConversationSnapshot {
    let mut conversation = Vec::new();
    let mut targets = HashMap::new();
    let mut entries = Vec::new();

    if let Some(rep) = replacement
        && !rep.text.is_empty()
    {
        entries.push(HookReadEntry::Replacement {
            text: rep.text.clone(),
            truncated: None,
        });
    }

    for past in history {
        let input_replaced = replacement.is_some_and(|rep| past.seq <= rep.through_run_seq);
        let input_bytes = if input_replaced {
            0
        } else {
            input_text_bytes(&past.input)
        };
        if !input_replaced {
            entries.push(HookReadEntry::Input {
                run_id: past.id.clone(),
                input: format_input_parts(&past.input),
                truncated: None,
            });
        }
        let max_past_turn = past.turns.last().map_or(0, |t| t.number);
        for turn in &past.turns {
            if is_turn_replaced(past.seq, turn.number, replacement) {
                continue;
            }
            let mut steered_bytes = 0usize;
            for msg in past
                .steered
                .iter()
                .filter(|m| m.delivered_turn == Some(turn.number))
            {
                steered_bytes = steered_bytes.saturating_add(input_text_bytes(&msg.input));
                entries.push(HookReadEntry::Input {
                    run_id: past.id.clone(),
                    input: format_input_parts(&msg.input),
                    truncated: None,
                });
            }
            conversation.push(ConversationReplySummary {
                message_id: turn.message_id.clone(),
                run_id: past.id.clone(),
                bytes: turn_text_bytes(input_bytes, steered_bytes, turn),
            });
            targets.insert(turn.message_id.0.clone(), (past.seq, turn.number));
            push_turn_entries(&mut entries, &past.id, turn, agent);
        }
        let trailing_replaced = replacement.is_some_and(|rep| past.seq < rep.through_run_seq);
        if !trailing_replaced {
            for msg in past
                .steered
                .iter()
                .filter(|m| m.delivered_turn.is_none_or(|t| t > max_past_turn))
            {
                entries.push(HookReadEntry::Input {
                    run_id: past.id.clone(),
                    input: format_input_parts(&msg.input),
                    truncated: None,
                });
            }
        }
    }

    let current_input_bytes = input_text_bytes(&state.run.input);
    entries.push(HookReadEntry::Input {
        run_id: state.run.id.clone(),
        input: format_input_parts(&state.run.input),
        truncated: None,
    });
    let max_current_turn = state.turns.last().map_or(0, |t| t.number);
    for turn in &state.turns {
        if is_turn_replaced(state.run.seq, turn.number, replacement) {
            continue;
        }
        let mut steered_bytes = 0usize;
        for msg in state
            .steered
            .iter()
            .filter(|m| m.delivered_turn == Some(turn.number))
        {
            steered_bytes = steered_bytes.saturating_add(input_text_bytes(&msg.input));
            entries.push(HookReadEntry::Input {
                run_id: state.run.id.clone(),
                input: format_input_parts(&msg.input),
                truncated: None,
            });
        }
        conversation.push(ConversationReplySummary {
            message_id: turn.message_id.clone(),
            run_id: state.run.id.clone(),
            bytes: turn_text_bytes(current_input_bytes, steered_bytes, turn),
        });
        targets.insert(turn.message_id.0.clone(), (state.run.seq, turn.number));
        push_turn_entries(&mut entries, &state.run.id, turn, agent);
    }
    for msg in state
        .steered
        .iter()
        .filter(|m| m.delivered_turn.is_some_and(|t| t > max_current_turn))
    {
        entries.push(HookReadEntry::Input {
            run_id: state.run.id.clone(),
            input: format_input_parts(&msg.input),
            truncated: None,
        });
    }

    ConversationSnapshot {
        conversation,
        targets,
        entries,
    }
}

struct CountWriter(usize);

impl io::Write for CountWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn json_byte_len<T: Serialize>(value: &T) -> usize {
    let mut counter = CountWriter(0);
    serde_json::to_writer(&mut counter, value).expect("protocol types always serialize");
    counter.0
}

fn parse_after_token(after: Option<&str>, total_entries: usize) -> Result<usize, ApiError> {
    let Some(token) = after else {
        return Ok(0);
    };
    let Some(rest) = token.strip_prefix('e') else {
        return Err(ApiError::Invalid("invalid 'after' token".into()));
    };
    if rest.is_empty() || rest.starts_with('0') || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ApiError::Invalid("invalid 'after' token".into()));
    }
    let idx: usize = rest
        .parse()
        .map_err(|_| ApiError::Invalid("invalid 'after' token".into()))?;
    if idx == 0 || idx >= total_entries {
        return Err(ApiError::Invalid("invalid 'after' token".into()));
    }
    Ok(idx)
}

fn mark_truncated(entry: &mut HookReadEntry) {
    match entry {
        HookReadEntry::Replacement { truncated, .. }
        | HookReadEntry::Input { truncated, .. }
        | HookReadEntry::Reply { truncated, .. }
        | HookReadEntry::ToolResult { truncated, .. } => {
            *truncated = Some(true);
        }
    }
}

fn largest_nonempty_text_field(entry: &mut HookReadEntry) -> Option<&mut String> {
    match entry {
        HookReadEntry::Replacement { text, .. } | HookReadEntry::ToolResult { text, .. } => {
            (!text.is_empty()).then_some(text)
        }
        HookReadEntry::Input { input, .. } => (!input.is_empty()).then_some(input),
        HookReadEntry::Reply {
            text, tool_calls, ..
        } => {
            let mut best_idx: Option<usize> = None;
            let mut best_len = if text.is_empty() {
                0
            } else {
                json_byte_len(text)
            };
            for (i, call) in tool_calls.iter().enumerate() {
                if !call.arguments.is_empty() {
                    let len = json_byte_len(&call.arguments);
                    if len > best_len {
                        best_len = len;
                        best_idx = Some(i);
                    }
                }
            }
            if best_len == 0 {
                None
            } else if let Some(i) = best_idx {
                Some(&mut tool_calls[i].arguments)
            } else {
                Some(text)
            }
        }
    }
}

fn truncate_string_to_json_budget(s: &mut String, max_json_bytes: usize) {
    if json_byte_len(&s.as_str()) <= max_json_bytes {
        return;
    }
    if max_json_bytes < 2 {
        s.clear();
        return;
    }
    let mut lo = 0usize;
    let mut hi = s.len();
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        let boundary = s.floor_char_boundary(mid);
        let probe = if boundary <= lo {
            // Advance past the next single char starting at `lo`.
            match s[lo..].chars().next() {
                Some(ch) => lo + ch.len_utf8(),
                None => break,
            }
        } else {
            boundary
        };
        if json_byte_len(&&s[..probe]) <= max_json_bytes {
            lo = probe;
        } else if probe == mid {
            hi = mid - 1;
        } else {
            // `probe` was larger than `mid` (a single multi-byte char didn't fit).
            break;
        }
    }
    s.truncate(lo);
}

fn truncate_entry_to_fit(mut entry: HookReadEntry, entry_budget: usize) -> HookReadEntry {
    mark_truncated(&mut entry);
    loop {
        let current_len = json_byte_len(&entry);
        if current_len <= entry_budget {
            break;
        }
        let excess = current_len - entry_budget;
        let Some(field) = largest_nonempty_text_field(&mut entry) else {
            break;
        };
        let field_json_len = json_byte_len(&field.as_str());
        let target_field_json_len = field_json_len.saturating_sub(excess);
        let before_len = field.len();
        truncate_string_to_json_budget(field, target_field_json_len);
        if field.len() == before_len {
            // Even clearing cannot reduce further if already empty; force shrink if stuck.
            field.clear();
        }
    }
    entry
}

/// Packs entries starting at `after` into a single `HookReadPage` whose
/// serialized JSON stays strictly below `max_message_bytes` (including room
/// for the JSON-RPC response envelope).
pub(crate) fn paginate_entries(
    entries: &[HookReadEntry],
    after: Option<&str>,
    max_message_bytes: usize,
) -> Result<HookReadPage, ApiError> {
    let start = parse_after_token(after, entries.len())?;

    // Leave room for the JSON-RPC response wrapper `{"jsonrpc":"2.0","id":...,"result":...}`.
    let envelope_margin = 128usize.min(max_message_bytes / 4);
    let page_budget = max_message_bytes.saturating_sub(envelope_margin);

    // `{"entries":[` (12) + `],"next":` (9) + `}` (1) = 22 bytes.
    const PAGE_STATIC_OVERHEAD: usize = 22;

    let mut page_entries: Vec<HookReadEntry> = Vec::new();
    let mut entries_bytes = 0usize;
    let mut idx = start;

    while idx < entries.len() {
        let next_token = (idx + 1 < entries.len()).then(|| format!("e{}", idx + 1));
        let next_len = next_token.as_ref().map_or(4, json_byte_len);
        let entry_len = json_byte_len(&entries[idx]);
        let comma = usize::from(!page_entries.is_empty());
        let candidate_total = PAGE_STATIC_OVERHEAD + entries_bytes + comma + entry_len + next_len;

        if candidate_total <= page_budget {
            page_entries.push(entries[idx].clone());
            entries_bytes += comma + entry_len;
            idx += 1;
        } else if !page_entries.is_empty() {
            break;
        } else {
            let entry_budget = page_budget.saturating_sub(PAGE_STATIC_OVERHEAD + next_len);
            let truncated = truncate_entry_to_fit(entries[idx].clone(), entry_budget);
            page_entries.push(truncated);
            idx += 1;
            break;
        }
    }

    let next = (idx < entries.len()).then(|| format!("e{idx}"));
    Ok(HookReadPage {
        entries: page_entries,
        next,
    })
}
