//! MCP implementation of [`crate::ports::ToolProvider`].

mod client;
mod schema;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use futures_util::future::join_all;
use rmcp::model::{
    CallToolRequest, CallToolRequestParams, CallToolResult, CancelledNotification,
    CancelledNotificationParam, ClientNotification, ClientRequest, ContentBlock,
    CustomNotification, ErrorCode, RequestMetaObject, ResourceContents, ServerResult,
};
use rmcp::service::{PeerRequestOptions, ServiceError};
use rmcp::transport::streamable_http_client::StreamableHttpError;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};

use crate::ports::{MissingContext, ToolInvocation, ToolProvider};
use crate::settings::{AgentSettings, AgentToolSettings, Bind, ToolServerSettings};
use crate::types::{
    JsonObject, MAX_REQUEST_IMAGE_BYTES, MAX_REQUEST_IMAGES, MAX_TOOL_IMAGE_BYTES, QualifiedTool,
    Run, ToolImage, ToolOutcome, ToolResult, ToolSpec,
};

use self::client::ServerManager;
pub(crate) use self::schema::is_valid_wire_name;
use self::schema::{strip_bound_parameters, wire_name_for};

const SYNTH_SESSION_EXPIRED_MSG: &str = "Session expired (HTTP 404)";
const SYNTH_STREAM_CLOSED_MSG: &str =
    "streamable HTTP response stream closed before its final response";

/// [`ToolProvider`] backed by MCP Streamable HTTP servers.
pub struct McpTools {
    servers: BTreeMap<String, Arc<ServerManager>>,
    agents: BTreeMap<String, BTreeMap<QualifiedTool, AgentToolSettings>>,
    cancel_grace: Duration,
    /// Tracks wire-name diagnostics already logged per `(agent, qualified_tool)`.
    logged_wire_issues: Mutex<HashSet<(String, QualifiedTool)>>,
    shutdown: CancellationToken,
}

impl Drop for McpTools {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl McpTools {
    /// Creates an [`McpTools`] provider without blocking on unreachable servers.
    ///
    /// Each configured server connects in the background with exponential
    /// backoff (and lazily on demand if called before the background loop runs).
    pub fn new(
        servers: &BTreeMap<String, ToolServerSettings>,
        agents: &BTreeMap<String, AgentSettings>,
        cancel_grace: Duration,
    ) -> Self {
        let shutdown = CancellationToken::new();

        let server_managers = servers
            .iter()
            .map(|(name, cfg)| {
                let mgr = ServerManager::new(name.clone(), cfg.clone(), shutdown.child_token());
                (name.clone(), mgr)
            })
            .collect();

        let agent_tools = agents
            .iter()
            .map(|(name, cfg)| (name.clone(), cfg.tools.clone()))
            .collect();

        Self {
            servers: server_managers,
            agents: agent_tools,
            cancel_grace,
            logged_wire_issues: Mutex::new(HashSet::new()),
            shutdown,
        }
    }

    fn log_wire_issue_once(&self, agent: &str, tool: &QualifiedTool) -> bool {
        let mut logged = self
            .logged_wire_issues
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        logged.insert((agent.to_owned(), tool.clone()))
    }
}

#[async_trait]
impl ToolProvider for McpTools {
    async fn specs(&self, agent: &str) -> Vec<ToolSpec> {
        let Some(agent_tools) = self.agents.get(agent) else {
            return Vec::new();
        };

        // Precompute wire names and detect duplicates across the agent's configured tools.
        let mut wire_counts: HashMap<String, usize> = HashMap::new();
        let mut wire_names: BTreeMap<&QualifiedTool, Option<String>> = BTreeMap::new();
        for tool in agent_tools.keys() {
            let wn = wire_name_for(tool);
            if let Some(ref name) = wn {
                *wire_counts.entry(name.clone()).or_insert(0) += 1;
            }
            wire_names.insert(tool, wn);
        }

        // Gather distinct servers needed by this agent and fetch their cached tool lists concurrently.
        let server_names: BTreeSet<&str> = agent_tools
            .keys()
            .map(|t| t.server.as_str())
            .filter(|s| self.servers.contains_key(*s))
            .collect();

        let fetched = join_all(server_names.into_iter().map(|name| async move {
            let mgr = Arc::clone(&self.servers[name]);
            let tools = mgr.cached_tools().await;
            (name, mgr, tools)
        }))
        .await;

        let mut by_server: HashMap<
            &str,
            (
                Arc<ServerManager>,
                Option<HashMap<String, rmcp::model::Tool>>,
            ),
        > = HashMap::new();
        for (name, mgr, tools_opt) in fetched {
            let map_opt = tools_opt.map(|tools| {
                tools
                    .into_iter()
                    .map(|t| (t.name.to_string(), t))
                    .collect::<HashMap<_, _>>()
            });
            by_server.insert(name, (mgr, map_opt));
        }

        let mut specs = Vec::new();

        for (qualified, tool_cfg) in agent_tools {
            let wire_name = match wire_names.get(qualified).and_then(|w| w.as_ref()) {
                Some(name) => {
                    if wire_counts.get(name).copied().unwrap_or(0) > 1 {
                        if self.log_wire_issue_once(agent, qualified) {
                            error!(
                                agent = %agent,
                                tool = %qualified,
                                wire_name = %name,
                                "duplicate tool wire_name within agent; omitting tool"
                            );
                        }
                        continue;
                    }
                    name.clone()
                }
                None => {
                    if self.log_wire_issue_once(agent, qualified) {
                        error!(
                            agent = %agent,
                            tool = %qualified,
                            "tool wire_name is invalid (must match ^[a-zA-Z0-9_-]{{1,64}}$); omitting tool"
                        );
                    }
                    continue;
                }
            };

            let Some((mgr, Some(server_tools))) = by_server.get(qualified.server.as_str()) else {
                // Server is unknown or currently down: only its own tools are omitted.
                continue;
            };

            let Some(mcp_tool) = server_tools.get(qualified.tool.as_str()) else {
                if mgr.should_log_once(agent, &format!("missing:{}", qualified.tool)) {
                    warn!(
                        agent = %agent,
                        server = %qualified.server,
                        tool = %qualified.tool,
                        "configured tool is not offered by MCP server; omitting tool"
                    );
                }
                continue;
            };

            let parameters = match strip_bound_parameters(&mcp_tool.input_schema, &tool_cfg.bind) {
                Ok(stripped) => stripped,
                Err(err) => {
                    if mgr.should_log_once(agent, &format!("strip:{}", qualified.tool)) {
                        error!(
                            agent = %agent,
                            server = %qualified.server,
                            tool = %qualified.tool,
                            error = %err,
                            "cannot safely strip bound parameters from tool schema; omitting tool"
                        );
                    }
                    continue;
                }
            };

            let description = mcp_tool
                .description
                .as_deref()
                .unwrap_or_default()
                .to_owned();

            specs.push(ToolSpec {
                tool: qualified.clone(),
                wire_name,
                description,
                parameters,
            });
        }

        specs
    }

    fn bound(
        &self,
        agent: &str,
        tool: &QualifiedTool,
        run: &Run,
    ) -> Result<JsonObject, MissingContext> {
        let Some(tool_cfg) = self.agents.get(agent).and_then(|tools| tools.get(tool)) else {
            return Ok(JsonObject::new());
        };

        let mut bound = JsonObject::new();
        for (param, rule) in &tool_cfg.bind {
            match rule {
                Bind::Context(key) => {
                    let val = run
                        .context
                        .get(key)
                        .ok_or_else(|| MissingContext(key.clone()))?;
                    bound.insert(param.clone(), Value::from(val));
                }
                Bind::SessionId => {
                    bound.insert(param.clone(), Value::String(run.session.to_string()));
                }
                Bind::RunId => {
                    bound.insert(param.clone(), Value::String(run.id.as_str().to_owned()));
                }
                Bind::Value(val) => {
                    bound.insert(param.clone(), Value::from(val));
                }
                Bind::Omit => {
                    // Omit parameters are absent from `bound`.
                }
            }
        }

        Ok(bound)
    }

    async fn call(&self, invocation: ToolInvocation, cancel: &CancellationToken) -> ToolResult {
        let Some(tool_cfg) = self
            .agents
            .get(&invocation.agent)
            .and_then(|tools| tools.get(&invocation.tool))
        else {
            return ToolResult::text(
                ToolOutcome::Error,
                format!(
                    "tool `{}` is not allowed for agent `{}`",
                    invocation.tool, invocation.agent
                ),
            );
        };

        let Some(server) = self.servers.get(&invocation.tool.server) else {
            return ToolResult::text(
                ToolOutcome::Error,
                format!("unknown tool server `{}`", invocation.tool.server),
            );
        };

        if cancel.is_cancelled() {
            return ToolResult::text(ToolOutcome::Cancelled, "tool call cancelled before sending");
        }

        // Security boundary: strip every bound key (including Omit) from model
        // arguments first, then insert `bound` last so core values always win.
        let mut final_args = invocation.arguments;
        for bound_key in tool_cfg.bind.keys() {
            final_args.remove(bound_key);
        }
        for (k, v) in invocation.bound {
            final_args.insert(k, v);
        }

        let mut meta = RequestMetaObject::new();
        meta.insert(
            "weftline/run_id".into(),
            Value::String(invocation.run_id.as_str().to_owned()),
        );
        meta.insert(
            "weftline/call_id".into(),
            Value::String(invocation.call_id.as_str().to_owned()),
        );

        let mut params = CallToolRequestParams::new(invocation.tool.tool.clone());
        params.arguments = Some(final_args);
        params.meta = Some(meta);

        let timeout = tool_cfg.timeout.unwrap_or(server.settings.timeout);

        let mut retried_after_expired_session = false;

        loop {
            let connected = tokio::select! {
                connected = server.ensure_connected() => connected,
                _ = cancel.cancelled() => {
                    return ToolResult::text(
                        ToolOutcome::Cancelled,
                        "tool call cancelled before sending",
                    );
                }
            };
            let conn = match connected {
                Ok(conn) => conn,
                Err(_) => {
                    return ToolResult::text(
                        ToolOutcome::Error,
                        format!(
                            "failed to connect to tool server `{}`",
                            invocation.tool.server
                        ),
                    );
                }
            };

            let req = ClientRequest::CallToolRequest(CallToolRequest::new(params.clone()));
            let options = PeerRequestOptions::with_timeout(timeout);

            let handle = match conn
                .service
                .peer()
                .send_cancellable_request(req, options)
                .await
            {
                Ok(handle) => handle,
                Err(err) => {
                    if !retried_after_expired_session && is_session_expired_post_rejection(&err) {
                        retried_after_expired_session = true;
                        server.invalidate(conn.generation);
                        continue;
                    }
                    return classify_service_error(&err, server, conn.generation);
                }
            };

            let request_id = handle.id.clone();
            let peer = handle.peer.clone();
            let mut response_fut = std::pin::pin!(handle.await_response());

            let response = tokio::select! {
                res = &mut response_fut => res,
                _ = cancel.cancelled() => {
                    // Send `notifications/cancelled` via `CustomNotification` so
                    // rmcp's transport does not immediately abort reading the
                    // response SSE stream while we wait up to `cancel_grace`.
                    let cancel_notif = ClientNotification::CustomNotification(
                        CustomNotification::new(
                            "notifications/cancelled",
                            Some(json!({
                                "requestId": request_id,
                                "reason": "run cancelled",
                            })),
                        ),
                    );
                    let _ = peer.send_notification(cancel_notif).await;

                    match tokio::time::timeout(self.cancel_grace, &mut response_fut).await {
                        Ok(res) => res,
                        Err(_) => {
                            let std_cancel = CancelledNotification::new(
                                CancelledNotificationParam::new(
                                    Some(request_id),
                                    Some("cancel grace elapsed".to_owned()),
                                ),
                            );
                            let _ = peer.send_notification(std_cancel.into()).await;
                            return ToolResult::text(
                                ToolOutcome::Unknown,
                                "tool call cancelled; no result arrived within cancel grace",
                            );
                        }
                    }
                }
            };

            match response {
                Ok(ServerResult::CallToolResult(call_result)) => {
                    let outcome = if call_result.is_error == Some(true) {
                        ToolOutcome::Error
                    } else {
                        ToolOutcome::Ok
                    };
                    let (text, images) = format_call_result(&call_result, invocation.accept_images);
                    return ToolResult {
                        outcome,
                        text,
                        images,
                    };
                }
                Ok(_) => {
                    return ToolResult::text(ToolOutcome::Unknown, "unexpected MCP response type");
                }
                Err(err) => {
                    // HTTP 404 on the POST itself (with Mcp-Session-Id) means the
                    // server rejected the unknown session before running the tool.
                    // Reconnect (which refreshes tools/list) and retry once.
                    if !retried_after_expired_session && is_session_expired_post_rejection(&err) {
                        retried_after_expired_session = true;
                        server.invalidate(conn.generation);
                        continue;
                    }
                    return classify_service_error(&err, server, conn.generation);
                }
            }
        }
    }
}

/// Returns `true` only when the POST request itself was rejected with HTTP 404
/// (`StreamableHttpError::SessionExpired`), never for a broken SSE stream.
fn is_session_expired_post_rejection(err: &ServiceError) -> bool {
    let ServiceError::TransportSend(dyn_err) = err else {
        return false;
    };
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(dyn_err.error.as_ref());
    while let Some(e) = current {
        if let Some(StreamableHttpError::SessionExpired) =
            e.downcast_ref::<StreamableHttpError<reqwest::Error>>()
        {
            return true;
        }
        current = e.source();
    }
    false
}

fn classify_service_error(
    err: &ServiceError,
    server: &ServerManager,
    generation: u64,
) -> ToolResult {
    match err {
        ServiceError::McpError(mcp_err) => {
            if mcp_err.code == ErrorCode::INTERNAL_ERROR
                && (mcp_err.message == SYNTH_SESSION_EXPIRED_MSG
                    || mcp_err.message == SYNTH_STREAM_CLOSED_MSG)
            {
                server.invalidate(generation);
                return ToolResult::text(ToolOutcome::Unknown, mcp_err.message.to_string());
            }
            ToolResult::text(
                ToolOutcome::Error,
                format!("MCP error {}: {}", mcp_err.code.0, mcp_err.message),
            )
        }
        ServiceError::Timeout { timeout } => ToolResult::text(
            ToolOutcome::Unknown,
            format!("tool call timed out after {}ms", timeout.as_millis()),
        ),
        ServiceError::TransportSend(dyn_err) => {
            classify_transport_send(dyn_err.error.as_ref(), server, generation)
        }
        ServiceError::TransportClosed => {
            server.invalidate(generation);
            ToolResult::text(
                ToolOutcome::Unknown,
                "transport closed before tool response arrived",
            )
        }
        ServiceError::Cancelled { .. } => {
            ToolResult::text(ToolOutcome::Unknown, "tool call cancelled")
        }
        ServiceError::UnexpectedResponse => {
            ToolResult::text(ToolOutcome::Unknown, "unexpected MCP response")
        }
        ServiceError::ResponseTooLarge { max_line_length } => ToolResult::text(
            ToolOutcome::Unknown,
            format!("tool response exceeded maximum line length ({max_line_length} bytes)"),
        ),
        _ => ToolResult::text(
            ToolOutcome::Unknown,
            "tool call failed with an unknown transport or protocol error",
        ),
    }
}

fn classify_transport_send(
    root: &(dyn std::error::Error + 'static),
    server: &ServerManager,
    generation: u64,
) -> ToolResult {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(root);
    while let Some(e) = current {
        if let Some(http_err) = e.downcast_ref::<StreamableHttpError<reqwest::Error>>() {
            match http_err {
                StreamableHttpError::Client(req_err) => {
                    server.invalidate(generation);
                    if req_err.is_connect() || req_err.is_builder() {
                        return ToolResult::text(
                            ToolOutcome::Error,
                            format!("failed to connect to tool server `{}`", server.name),
                        );
                    }
                    return ToolResult::text(
                        ToolOutcome::Unknown,
                        "HTTP transport error after sending tool request",
                    );
                }
                StreamableHttpError::ReservedHeaderConflict(_) => {
                    return ToolResult::text(
                        ToolOutcome::Error,
                        "invalid MCP transport header configuration",
                    );
                }
                StreamableHttpError::SessionRecoveryTimeout => {
                    server.invalidate(generation);
                    return ToolResult::text(
                        ToolOutcome::Unknown,
                        "session recovery timed out while tool call was in flight",
                    );
                }
                StreamableHttpError::SessionExpired => {
                    server.invalidate(generation);
                    return ToolResult::text(ToolOutcome::Unknown, "MCP session expired");
                }
                StreamableHttpError::HttpStatus(status_err) => {
                    return ToolResult::text(
                        ToolOutcome::Unknown,
                        format!("MCP server returned HTTP {}", status_err.status),
                    );
                }
                _ => {
                    server.invalidate(generation);
                    return ToolResult::text(ToolOutcome::Unknown, "MCP transport error");
                }
            }
        }
        if let Some(req_err) = e.downcast_ref::<reqwest::Error>() {
            server.invalidate(generation);
            if req_err.is_connect() || req_err.is_builder() {
                return ToolResult::text(
                    ToolOutcome::Error,
                    format!("failed to connect to tool server `{}`", server.name),
                );
            }
            return ToolResult::text(
                ToolOutcome::Unknown,
                "HTTP transport error after sending tool request",
            );
        }
        current = e.source();
    }

    server.invalidate(generation);
    ToolResult::text(ToolOutcome::Unknown, "transport send error")
}

/// Validates and decodes an MCP image content block.
///
/// Accepts PNG, JPEG, and WebP up to [`MAX_TOOL_IMAGE_BYTES`] decoded bytes,
/// verifying that the decoded header matches the declared MIME type.
fn decode_tool_image(mime_type: &str, data_base64: &str) -> Result<ToolImage, &'static str> {
    let canonical_mime = match mime_type.trim().to_ascii_lowercase().as_str() {
        "image/png" => "image/png",
        "image/jpeg" => "image/jpeg",
        "image/webp" => "image/webp",
        _ => return Err("unsupported image type"),
    };

    if data_base64.is_empty() {
        return Err("empty image");
    }

    // Reject oversized base64 before allocating the decoded buffer.
    const MAX_BASE64_BYTES: usize = MAX_TOOL_IMAGE_BYTES.div_ceil(3) * 4;
    if data_base64.len() > MAX_BASE64_BYTES {
        return Err("exceeds 5 MiB limit");
    }

    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data_base64)
        .map_err(|_| "invalid base64")?;

    if bytes.is_empty() {
        return Err("empty image");
    }
    if bytes.len() > MAX_TOOL_IMAGE_BYTES {
        return Err("exceeds 5 MiB limit");
    }
    if !matches_image_signature(canonical_mime, &bytes) {
        return Err("file signature does not match mime type");
    }

    Ok(ToolImage {
        mime_type: canonical_mime.to_owned(),
        data: bytes,
    })
}

fn matches_image_signature(canonical_mime: &str, bytes: &[u8]) -> bool {
    match canonical_mime {
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(&[0xFF, 0xD8, 0xFF]),
        "image/webp" => bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
        _ => false,
    }
}

fn format_call_result(result: &CallToolResult, accept_images: bool) -> (String, Vec<ToolImage>) {
    let mut parts = Vec::new();
    let mut images = Vec::new();
    let mut total_image_bytes: usize = 0;
    let mut has_text = false;

    for block in &result.content {
        match block {
            ContentBlock::Text(text) => {
                has_text = true;
                parts.push(text.text.clone());
            }
            ContentBlock::Image(image) => {
                if !accept_images {
                    parts.push(format!("[image {} omitted]", image.mime_type));
                    continue;
                }
                match decode_tool_image(&image.mime_type, &image.data) {
                    Ok(decoded) => {
                        if images.len() >= MAX_REQUEST_IMAGES {
                            parts.push(format!(
                                "[image {} omitted: image count limit reached]",
                                decoded.mime_type
                            ));
                        } else if total_image_bytes.saturating_add(decoded.data.len())
                            > MAX_REQUEST_IMAGE_BYTES
                        {
                            parts.push(format!(
                                "[image {} omitted: total image size limit exceeded]",
                                decoded.mime_type
                            ));
                        } else {
                            total_image_bytes += decoded.data.len();
                            parts.push(format!("[image {}]", decoded.mime_type));
                            images.push(decoded);
                        }
                    }
                    Err(reason) => {
                        parts.push(format!("[image {} omitted: {reason}]", image.mime_type));
                    }
                }
            }
            ContentBlock::Audio(audio) => {
                parts.push(format!("[audio {} omitted]", audio.mime_type));
            }
            ContentBlock::Resource(embedded) => match &embedded.resource {
                ResourceContents::TextResourceContents { mime_type, uri, .. }
                | ResourceContents::BlobResourceContents { mime_type, uri, .. } => {
                    if let Some(mt) = mime_type {
                        parts.push(format!("[resource {mt} omitted]"));
                    } else {
                        parts.push(format!("[resource {uri} omitted]"));
                    }
                }
                _ => {
                    parts.push("[resource omitted]".to_owned());
                }
            },
            ContentBlock::ResourceLink(link) => {
                if let Some(mt) = &link.mime_type {
                    parts.push(format!("[resource_link {mt} omitted]"));
                } else {
                    parts.push(format!("[resource_link {} omitted]", link.uri));
                }
            }
            _ => {
                parts.push("[content omitted]".to_owned());
            }
        }
    }

    if !has_text
        && let Some(structured) = &result.structured_content
        && let Ok(serialized) = serde_json::to_string(structured)
    {
        parts.push(serialized);
    }

    (parts.join("\n"), images)
}
