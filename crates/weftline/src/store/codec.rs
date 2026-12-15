//! Encoding and decoding helpers for SQLite columns.

use std::io;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::ports::{StoreError, StoreResult};
use crate::types::{
    EventType, HookMode, HookPoint, RunStatus, Timestamp, ToolCallStatus, ToolOutcome,
};

pub(crate) fn db_err<E>(err: E) -> StoreError
where
    E: std::error::Error + Send + Sync + 'static,
{
    StoreError::Database(Box::new(err))
}

pub(crate) fn corrupt_err(msg: impl Into<String>) -> StoreError {
    StoreError::Database(Box::new(io::Error::new(
        io::ErrorKind::InvalidData,
        msg.into(),
    )))
}

pub(crate) fn to_json<T: Serialize>(value: &T) -> StoreResult<String> {
    serde_json::to_string(value).map_err(db_err)
}

pub(crate) fn from_json<T: DeserializeOwned>(text: &str) -> StoreResult<T> {
    serde_json::from_str(text).map_err(db_err)
}

/// Fixed-width UTC RFC3339 with nanosecond precision so SQLite lexicographical
/// comparison matches chronological order across all 4-digit years.
pub(crate) fn format_timestamp(ts: Timestamp) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

pub(crate) fn parse_timestamp(text: &str) -> StoreResult<Timestamp> {
    DateTime::parse_from_rfc3339(text)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(db_err)
}

pub(crate) fn parse_run_status(text: &str) -> StoreResult<RunStatus> {
    match text {
        "queued" => Ok(RunStatus::Queued),
        "running" => Ok(RunStatus::Running),
        "suspended" => Ok(RunStatus::Suspended),
        "resuming" => Ok(RunStatus::Resuming),
        "cancelling" => Ok(RunStatus::Cancelling),
        "completed" => Ok(RunStatus::Completed),
        "failed" => Ok(RunStatus::Failed),
        "cancelled" => Ok(RunStatus::Cancelled),
        other => Err(corrupt_err(format!("unknown run status: {other}"))),
    }
}

pub(crate) fn parse_tool_call_status(text: &str) -> StoreResult<ToolCallStatus> {
    match text {
        "pending" => Ok(ToolCallStatus::Pending),
        "started" => Ok(ToolCallStatus::Started),
        "done" => Ok(ToolCallStatus::Done),
        other => Err(corrupt_err(format!("unknown tool call status: {other}"))),
    }
}

pub(crate) fn tool_outcome_str(outcome: ToolOutcome) -> &'static str {
    match outcome {
        ToolOutcome::Ok => "ok",
        ToolOutcome::Error => "error",
        ToolOutcome::Blocked => "blocked",
        ToolOutcome::Cancelled => "cancelled",
        ToolOutcome::Unknown => "unknown",
    }
}

pub(crate) fn parse_tool_outcome(text: &str) -> StoreResult<ToolOutcome> {
    match text {
        "ok" => Ok(ToolOutcome::Ok),
        "error" => Ok(ToolOutcome::Error),
        "blocked" => Ok(ToolOutcome::Blocked),
        "cancelled" => Ok(ToolOutcome::Cancelled),
        "unknown" => Ok(ToolOutcome::Unknown),
        other => Err(corrupt_err(format!("unknown tool outcome: {other}"))),
    }
}

pub(crate) fn hook_point_str(point: HookPoint) -> &'static str {
    match point {
        HookPoint::RunBefore => "run.before",
        HookPoint::ModelBefore => "model.before",
        HookPoint::ToolBefore => "tool.before",
    }
}

pub(crate) fn hook_mode_str(mode: HookMode) -> &'static str {
    match mode {
        HookMode::Mutate => "mutate",
        HookMode::Gate => "gate",
    }
}

pub(crate) fn parse_event_type(text: &str) -> StoreResult<EventType> {
    match text {
        "run.queued" => Ok(EventType::RunQueued),
        "run.started" => Ok(EventType::RunStarted),
        "run.suspended" => Ok(EventType::RunSuspended),
        "run.resumed" => Ok(EventType::RunResumed),
        "run.completed" => Ok(EventType::RunCompleted),
        "run.failed" => Ok(EventType::RunFailed),
        "run.cancelled" => Ok(EventType::RunCancelled),
        "run.steered" => Ok(EventType::RunSteered),
        "message.completed" => Ok(EventType::MessageCompleted),
        "model.completed" => Ok(EventType::ModelCompleted),
        "session.reset" => Ok(EventType::SessionReset),
        "tool.started" => Ok(EventType::ToolStarted),
        "tool.completed" => Ok(EventType::ToolCompleted),
        other => Err(corrupt_err(format!("unknown event type: {other}"))),
    }
}
