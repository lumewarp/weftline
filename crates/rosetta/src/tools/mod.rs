//! MCP implementation of [`crate::ports::ToolProvider`].

mod client;
mod schema;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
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
use crate::types::{JsonObject, QualifiedTool, Run, ToolOutcome, ToolResult, ToolSpec};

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
            return ToolResult {
                outcome: ToolOutcome::Error,
                text: format!(
                    "tool `{}` is not allowed for agent `{}`",
                    invocation.tool, invocation.agent
                ),
            };
        };

        let Some(server) = self.servers.get(&invocation.tool.server) else {
            return ToolResult {
                outcome: ToolOutcome::Error,
                text: format!("unknown tool server `{}`", invocation.tool.server),
            };
        };

        if cancel.is_cancelled() {
            return ToolResult {
                outcome: ToolOutcome::Cancelled,
                text: "tool call cancelled before sending".to_owned(),
            };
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
            "rosetta/run_id".into(),
            Value::String(invocation.run_id.as_str().to_owned()),
        );
        meta.insert(
            "rosetta/call_id".into(),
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
                    return ToolResult {
                        outcome: ToolOutcome::Cancelled,
                        text: "tool call cancelled before sending".to_owned(),
                    };
                }
            };
            let conn = match connected {
                Ok(conn) => conn,
                Err(_) => {
                    return ToolResult {
                        outcome: ToolOutcome::Error,
                        text: format!(
                            "failed to connect to tool server `{}`",
                            invocation.tool.server
                        ),
                    };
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
                            return ToolResult {
                                outcome: ToolOutcome::Unknown,
                                text: "tool call cancelled; no result arrived within cancel grace"
                                    .to_owned(),
                            };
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
                    return ToolResult {
                        outcome,
                        text: format_call_result(&call_result),
                    };
                }
                Ok(_) => {
                    return ToolResult {
                        outcome: ToolOutcome::Unknown,
                        text: "unexpected MCP response type".to_owned(),
                    };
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
                return ToolResult {
                    outcome: ToolOutcome::Unknown,
                    text: mcp_err.message.to_string(),
                };
            }
            ToolResult {
                outcome: ToolOutcome::Error,
                text: format!("MCP error {}: {}", mcp_err.code.0, mcp_err.message),
            }
        }
        ServiceError::Timeout { timeout } => ToolResult {
            outcome: ToolOutcome::Unknown,
            text: format!("tool call timed out after {}ms", timeout.as_millis()),
        },
        ServiceError::TransportSend(dyn_err) => {
            classify_transport_send(dyn_err.error.as_ref(), server, generation)
        }
        ServiceError::TransportClosed => {
            server.invalidate(generation);
            ToolResult {
                outcome: ToolOutcome::Unknown,
                text: "transport closed before tool response arrived".to_owned(),
            }
        }
        ServiceError::Cancelled { .. } => ToolResult {
            outcome: ToolOutcome::Unknown,
            text: "tool call cancelled".to_owned(),
        },
        ServiceError::UnexpectedResponse => ToolResult {
            outcome: ToolOutcome::Unknown,
            text: "unexpected MCP response".to_owned(),
        },
        ServiceError::ResponseTooLarge { max_line_length } => ToolResult {
            outcome: ToolOutcome::Unknown,
            text: format!("tool response exceeded maximum line length ({max_line_length} bytes)"),
        },
        _ => ToolResult {
            outcome: ToolOutcome::Unknown,
            text: "tool call failed with an unknown transport or protocol error".to_owned(),
        },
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
                        return ToolResult {
                            outcome: ToolOutcome::Error,
                            text: format!("failed to connect to tool server `{}`", server.name),
                        };
                    }
                    return ToolResult {
                        outcome: ToolOutcome::Unknown,
                        text: "HTTP transport error after sending tool request".to_owned(),
                    };
                }
                StreamableHttpError::ReservedHeaderConflict(_) => {
                    return ToolResult {
                        outcome: ToolOutcome::Error,
                        text: "invalid MCP transport header configuration".to_owned(),
                    };
                }
                StreamableHttpError::SessionRecoveryTimeout => {
                    server.invalidate(generation);
                    return ToolResult {
                        outcome: ToolOutcome::Unknown,
                        text: "session recovery timed out while tool call was in flight".to_owned(),
                    };
                }
                StreamableHttpError::SessionExpired => {
                    server.invalidate(generation);
                    return ToolResult {
                        outcome: ToolOutcome::Unknown,
                        text: "MCP session expired".to_owned(),
                    };
                }
                StreamableHttpError::HttpStatus(status_err) => {
                    return ToolResult {
                        outcome: ToolOutcome::Unknown,
                        text: format!("MCP server returned HTTP {}", status_err.status),
                    };
                }
                _ => {
                    server.invalidate(generation);
                    return ToolResult {
                        outcome: ToolOutcome::Unknown,
                        text: "MCP transport error".to_owned(),
                    };
                }
            }
        }
        if let Some(req_err) = e.downcast_ref::<reqwest::Error>() {
            server.invalidate(generation);
            if req_err.is_connect() || req_err.is_builder() {
                return ToolResult {
                    outcome: ToolOutcome::Error,
                    text: format!("failed to connect to tool server `{}`", server.name),
                };
            }
            return ToolResult {
                outcome: ToolOutcome::Unknown,
                text: "HTTP transport error after sending tool request".to_owned(),
            };
        }
        current = e.source();
    }

    server.invalidate(generation);
    ToolResult {
        outcome: ToolOutcome::Unknown,
        text: "transport send error".to_owned(),
    }
}

fn format_call_result(result: &CallToolResult) -> String {
    let mut parts = Vec::new();
    let mut has_text = false;

    for block in &result.content {
        match block {
            ContentBlock::Text(text) => {
                has_text = true;
                parts.push(text.text.clone());
            }
            ContentBlock::Image(image) => {
                parts.push(format!("[image {} omitted]", image.mime_type));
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

    parts.join("\n")
}
