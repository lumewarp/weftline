//! OpenAI-compatible implementation of [`crate::ports::LlmClient`].

mod accumulate;
mod retry;
mod wire;

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use eventsource_stream::{EventStreamError, Eventsource};
use futures_util::{StreamExt, stream};
use http::StatusCode;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::llm::accumulate::StreamAccumulator;
use crate::llm::retry::{
    DEFAULT_RETRY_BASE_DELAY, backoff_delay, is_retryable_status, is_retryable_transport_error,
    parse_retry_after,
};
use crate::llm::wire::{StreamChunk, build_request, is_context_too_long, truncate_body};
use crate::ports::{LlmClient, LlmError};
use crate::settings::ModelSettings;
use crate::types::{ChatReply, ChatRequest};

/// Maximum bytes read from an error or non-SSE response body.
const MAX_READ_ERROR_BYTES: usize = 64 * 1024;

/// Default connect timeout per HTTP client.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

struct ModelEntry {
    settings: ModelSettings,
    endpoint: String,
    client: reqwest::Client,
}

/// OpenAI-compatible Chat Completions streaming client.
pub struct OpenAiClient {
    models: BTreeMap<String, ModelEntry>,
    retry_base_delay: Duration,
}

impl OpenAiClient {
    /// Builds a client from configured models.
    pub fn new(models: BTreeMap<String, ModelSettings>) -> Result<OpenAiClient, LlmError> {
        let mut entries = BTreeMap::new();
        for (name, settings) in models {
            let connect_timeout = DEFAULT_CONNECT_TIMEOUT.min(settings.total_timeout);
            // Do not set reqwest's total `.timeout(...)`: it would cut long healthy streams.
            // Idle silence between bytes and overall deadline are enforced explicitly.
            let client = reqwest::Client::builder()
                .connect_timeout(connect_timeout)
                .build()
                .map_err(|e| LlmError::Failed(format!("failed to build HTTP client: {e}")))?;

            let endpoint = format!(
                "{}/chat/completions",
                settings.base_url.trim_end_matches('/')
            );
            entries.insert(
                name,
                ModelEntry {
                    settings,
                    endpoint,
                    client,
                },
            );
        }

        Ok(Self {
            models: entries,
            retry_base_delay: DEFAULT_RETRY_BASE_DELAY,
        })
    }

    /// Overrides the base delay used for exponential backoff (useful in tests).
    pub fn with_retry_base_delay(mut self, delay: Duration) -> Self {
        self.retry_base_delay = delay;
        self
    }
}

enum AttemptOutcome {
    Done(ChatReply),
    Retry {
        delay: Option<Duration>,
        reason: String,
    },
    Fail(LlmError),
}

enum StreamReadError {
    Cancelled,
    IdleTimeout,
    TotalTimeout,
    Transport(reqwest::Error),
}

#[async_trait]
impl LlmClient for OpenAiClient {
    async fn chat(
        &self,
        request: ChatRequest,
        on_text: &(dyn for<'a> Fn(&'a str) + Send + Sync),
        cancel: &CancellationToken,
    ) -> Result<ChatReply, LlmError> {
        if cancel.is_cancelled() {
            return Err(LlmError::Cancelled);
        }

        let entry = self
            .models
            .get(&request.model)
            .ok_or_else(|| LlmError::Failed(format!("unknown model '{}'", request.model)))?;

        let deadline = Instant::now() + entry.settings.total_timeout;
        let max_attempts = entry.settings.max_retries.saturating_add(1);

        let body = build_request(
            &entry.settings.model,
            entry.settings.echo_reasoning,
            &request,
        );
        let body_bytes = serde_json::to_vec(&body)
            .map_err(|e| LlmError::Failed(format!("failed to serialize chat request: {e}")))?;

        let mut last_reason = String::new();

        for attempt in 0..max_attempts {
            if cancel.is_cancelled() {
                return Err(LlmError::Cancelled);
            }
            if Instant::now() >= deadline {
                return Err(LlmError::Failed("total timeout exceeded".to_owned()));
            }

            match run_attempt(entry, &body_bytes, deadline, on_text, cancel).await {
                AttemptOutcome::Done(reply) => return Ok(reply),
                AttemptOutcome::Fail(err) => return Err(err),
                AttemptOutcome::Retry { delay, reason } => {
                    last_reason = reason;
                    if attempt + 1 >= max_attempts {
                        break;
                    }
                    let wait =
                        delay.unwrap_or_else(|| backoff_delay(self.retry_base_delay, attempt));
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() || wait >= remaining {
                        return Err(LlmError::Failed(format!(
                            "total timeout exceeded before retry: {last_reason}"
                        )));
                    }
                    tracing::warn!(
                        attempt = attempt + 1,
                        max_attempts,
                        wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
                        reason = ?last_reason,
                        "model request failed; retrying"
                    );
                    if !wait.is_zero() {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Err(LlmError::Cancelled),
                            _ = tokio::time::sleep(wait) => {}
                        }
                    }
                }
            }
        }

        Err(LlmError::Failed(format!(
            "request failed after {max_attempts} attempt(s): {last_reason}"
        )))
    }
}

async fn run_attempt(
    entry: &ModelEntry,
    body_bytes: &[u8],
    deadline: Instant,
    on_text: &(dyn Fn(&str) + Send + Sync),
    cancel: &CancellationToken,
) -> AttemptOutcome {
    let mut req = entry
        .client
        .post(&entry.endpoint)
        .header(http::header::CONTENT_TYPE, "application/json")
        .header(http::header::ACCEPT, "text/event-stream")
        .body(body_bytes.to_vec());

    if let Some(api_key) = &entry.settings.api_key {
        req = req.bearer_auth(api_key.expose());
    }

    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return AttemptOutcome::Fail(LlmError::Failed("total timeout exceeded".to_owned()));
    }
    let header_wait = remaining.min(entry.settings.idle_timeout);

    let response = tokio::select! {
        biased;
        _ = cancel.cancelled() => return AttemptOutcome::Fail(LlmError::Cancelled),
        res = tokio::time::timeout(header_wait, req.send()) => match res {
            Ok(Ok(resp)) => resp,
            Ok(Err(err)) => {
                let retryable = is_retryable_transport_error(&err);
                let reason = format!("transport error: {}", err.without_url());
                if retryable {
                    return AttemptOutcome::Retry { delay: None, reason };
                }
                return AttemptOutcome::Fail(LlmError::Failed(reason));
            }
            Err(_) => {
                if Instant::now() >= deadline {
                    return AttemptOutcome::Fail(LlmError::Failed("total timeout exceeded".to_owned()));
                }
                return AttemptOutcome::Fail(LlmError::Failed(
                    "idle timeout waiting for response headers".to_owned(),
                ));
            }
        },
    };

    let status = response.status();
    let headers = response.headers().clone();

    if !status.is_success() {
        let body = match read_bounded_body(response, entry.settings.idle_timeout, deadline, cancel)
            .await
        {
            Ok(text) => text,
            Err(err) => return AttemptOutcome::Fail(err),
        };
        let short = truncate_body(&body);

        if status == StatusCode::BAD_REQUEST && is_context_too_long(&body) {
            return AttemptOutcome::Fail(LlmError::ContextTooLong(format!("HTTP 400: {short}")));
        }

        if is_retryable_status(status, &body) {
            let delay = parse_retry_after(&headers, Utc::now());
            return AttemptOutcome::Retry {
                delay,
                reason: format!("HTTP {}: {short}", status.as_u16()),
            };
        }

        return AttemptOutcome::Fail(LlmError::Failed(format!(
            "HTTP {}: {short}",
            status.as_u16()
        )));
    }

    // Guard against gateways returning a 200 JSON/HTML error page instead of SSE.
    if let Some(ct) = headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    {
        let media_type = ct.split(';').next().unwrap_or("").trim();
        if !media_type.eq_ignore_ascii_case("text/event-stream") {
            let body =
                match read_bounded_body(response, entry.settings.idle_timeout, deadline, cancel)
                    .await
                {
                    Ok(text) => text,
                    Err(err) => return AttemptOutcome::Fail(err),
                };
            let short = truncate_body(&body);
            return AttemptOutcome::Fail(LlmError::Failed(format!(
                "HTTP {}: expected text/event-stream (not SSE), got '{media_type}': {short}",
                status.as_u16()
            )));
        }
    }

    consume_sse_stream(
        response,
        entry.settings.idle_timeout,
        deadline,
        on_text,
        cancel,
    )
    .await
}

async fn consume_sse_stream(
    response: reqwest::Response,
    idle_timeout: Duration,
    deadline: Instant,
    on_text: &(dyn Fn(&str) + Send + Sync),
    cancel: &CancellationToken,
) -> AttemptOutcome {
    let cancel_clone = cancel.clone();
    let byte_stream = response.bytes_stream();

    let guarded_bytes = stream::unfold(byte_stream, move |mut s| {
        let cancel = cancel_clone.clone();
        async move {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Some((Err(StreamReadError::TotalTimeout), s));
            }
            let wait = remaining.min(idle_timeout);
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => Some(Err(StreamReadError::Cancelled)),
                res = tokio::time::timeout(wait, s.next()) => match res {
                    Ok(Some(Ok(bytes))) => Some(Ok(bytes)),
                    Ok(Some(Err(err))) => Some(Err(StreamReadError::Transport(err))),
                    Ok(None) => None,
                    Err(_) => {
                        if Instant::now() >= deadline {
                            Some(Err(StreamReadError::TotalTimeout))
                        } else {
                            Some(Err(StreamReadError::IdleTimeout))
                        }
                    }
                },
            };
            next.map(|item| (item, s))
        }
    });

    let mut sse_stream = Box::pin(guarded_bytes.eventsource());
    let mut acc = StreamAccumulator::default();

    while let Some(item) = sse_stream.next().await {
        match item {
            Ok(event) => {
                if event.event.eq_ignore_ascii_case("keepalive")
                    || event.event.eq_ignore_ascii_case("ping")
                {
                    continue;
                }
                if event.event.eq_ignore_ascii_case("error") {
                    return AttemptOutcome::Fail(LlmError::Failed(format!(
                        "stream error event: {}",
                        truncate_body(&event.data)
                    )));
                }

                let data = event.data.trim();
                if data.is_empty() {
                    continue;
                }
                if data == "[DONE]" {
                    acc.mark_done();
                    break;
                }

                let chunk: StreamChunk = match serde_json::from_str(data) {
                    Ok(c) => c,
                    Err(e) => {
                        return AttemptOutcome::Fail(LlmError::Failed(format!(
                            "invalid JSON in SSE frame: {e}"
                        )));
                    }
                };

                if let Err(err) = acc.push_chunk(chunk, on_text) {
                    return AttemptOutcome::Fail(err);
                }
            }
            Err(EventStreamError::Transport(StreamReadError::Cancelled)) => {
                return AttemptOutcome::Fail(LlmError::Cancelled);
            }
            Err(EventStreamError::Transport(StreamReadError::IdleTimeout)) => {
                return AttemptOutcome::Fail(LlmError::Failed(
                    "idle timeout waiting for stream chunk".to_owned(),
                ));
            }
            Err(EventStreamError::Transport(StreamReadError::TotalTimeout)) => {
                return AttemptOutcome::Fail(LlmError::Failed(
                    "total timeout exceeded during stream".to_owned(),
                ));
            }
            Err(EventStreamError::Transport(StreamReadError::Transport(err))) => {
                let msg = err.without_url().to_string();
                if !acc.saw_output() {
                    return AttemptOutcome::Retry {
                        delay: None,
                        reason: format!("stream disconnected: {msg}"),
                    };
                }
                return AttemptOutcome::Fail(LlmError::Failed(format!(
                    "stream disconnected after partial output: {msg}"
                )));
            }
            Err(EventStreamError::Utf8(err)) => {
                return AttemptOutcome::Fail(LlmError::Failed(format!(
                    "invalid UTF-8 in SSE stream: {err}"
                )));
            }
            Err(EventStreamError::Parser(err)) => {
                return AttemptOutcome::Fail(LlmError::Failed(format!("SSE parse error: {err}")));
            }
        }
    }

    if acc.ended_without_anything() {
        return AttemptOutcome::Retry {
            delay: None,
            reason: "stream ended without any output".to_owned(),
        };
    }

    match acc.finalize() {
        Ok(reply) => AttemptOutcome::Done(reply),
        Err(err) => AttemptOutcome::Fail(err),
    }
}

async fn read_bounded_body(
    response: reqwest::Response,
    idle_timeout: Duration,
    deadline: Instant,
    cancel: &CancellationToken,
) -> Result<String, LlmError> {
    let mut stream = response.bytes_stream();
    let mut buf = Vec::new();

    while buf.len() < MAX_READ_ERROR_BYTES {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let wait = remaining.min(idle_timeout);
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(LlmError::Cancelled),
            res = tokio::time::timeout(wait, stream.next()) => match res {
                Ok(Some(Ok(chunk))) => {
                    let take = (MAX_READ_ERROR_BYTES - buf.len()).min(chunk.len());
                    buf.extend_from_slice(&chunk[..take]);
                }
                Ok(Some(Err(_))) | Ok(None) | Err(_) => break,
            },
        }
    }

    Ok(String::from_utf8_lossy(&buf).into_owned())
}
