//! Per-server MCP Streamable HTTP connection manager.
//!
//! Each server connects in the background (with exponential backoff) and lazily
//! on demand without blocking `McpTools::new`. `tools/list` is cached per
//! server, refreshed after every reconnect, refreshed on
//! `notifications/tools/list_changed`, and polled every [`TOOL_REFRESH_INTERVAL`]:
//! a stateless server can restart with other tools without core noticing.
//!
//! `reinit_on_expired_session` is disabled on the rmcp transport so that
//! `ServerManager` handles session expiry explicitly, refreshes `tools/list`
//! on the new session, and controls any retry after an HTTP 404 rejection.

use std::collections::HashSet;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rmcp::ClientHandler;
use rmcp::model::Tool as McpTool;
use rmcp::service::{NotificationContext, RoleClient, RunningService, ServiceExt};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::common::client_side_sse::NeverRetry;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::settings::ToolServerSettings;
use crate::types::MAX_REQUEST_IMAGE_BYTES;

const INITIAL_BACKOFF: Duration = Duration::from_millis(50);
const MAX_BACKOFF: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT_CAP: Duration = Duration::from_secs(5);
const TOOL_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
/// Room for the largest accepted images as base64, plus text. The default of rmcp
/// (16 MiB) is already too small for those.
const MAX_RESPONSE_BYTES: usize = MAX_REQUEST_IMAGE_BYTES / 3 * 4 + 8 * 1024 * 1024;
const MAX_CONCURRENT_POSTS: usize = 64;

#[derive(Clone)]
pub(crate) struct McpClientHandler {
    list_changed: Arc<Notify>,
}

impl ClientHandler for McpClientHandler {
    fn on_tool_list_changed(
        &self,
        _context: NotificationContext<RoleClient>,
    ) -> impl Future<Output = ()> + Send + '_ {
        self.list_changed.notify_one();
        std::future::ready(())
    }
}

pub(crate) struct ConnectedServer {
    pub(crate) generation: u64,
    pub(crate) service: RunningService<RoleClient, McpClientHandler>,
}

struct ServerState {
    connection: Option<Arc<ConnectedServer>>,
    tools: Vec<McpTool>,
    generation: u64,
    /// Set while the server is unreachable. No one tries to connect before
    /// `retry_at`, so a server that is down costs callers nothing.
    outage: Option<Outage>,
    /// `(agent, tool_name)` pairs for which missing-tool or schema-strip
    /// diagnostics have already been logged for the current tool-list snapshot.
    logged_diagnostics: HashSet<(String, String)>,
}

#[derive(Clone, Copy)]
struct Outage {
    backoff: Duration,
    retry_at: Instant,
}

pub(crate) struct ServerManager {
    pub(crate) name: String,
    pub(crate) settings: ToolServerSettings,
    state: Mutex<ServerState>,
    connect_lock: AsyncMutex<()>,
    reconnect_notify: Notify,
    list_changed_notify: Arc<Notify>,
    refresh_interval: Duration,
    shutdown: CancellationToken,
}

impl ServerManager {
    pub(crate) fn new(
        name: String,
        settings: ToolServerSettings,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        Self::with_refresh_interval(name, settings, TOOL_REFRESH_INTERVAL, shutdown)
    }

    fn with_refresh_interval(
        name: String,
        settings: ToolServerSettings,
        refresh_interval: Duration,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        let manager = Arc::new(Self {
            name,
            settings,
            state: Mutex::new(ServerState {
                connection: None,
                tools: Vec::new(),
                generation: 0,
                outage: None,
                logged_diagnostics: HashSet::new(),
            }),
            connect_lock: AsyncMutex::new(()),
            reconnect_notify: Notify::new(),
            list_changed_notify: Arc::new(Notify::new()),
            refresh_interval,
            shutdown,
        });

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let bg = Arc::clone(&manager);
            handle.spawn(async move {
                bg.background_loop().await;
            });
        }

        manager
    }

    /// Returns a snapshot of cached tools if connected; otherwise attempts a
    /// single lazy connection so callers right after `McpTools::new` do not
    /// have to wait for a background backoff tick. Returns `None` if the server
    /// is currently disconnected.
    pub(crate) async fn cached_tools(&self) -> Option<Vec<McpTool>> {
        if let Some(tools) = self.connected_tools_snapshot() {
            return Some(tools);
        }
        let _ = self.ensure_connected().await;
        self.connected_tools_snapshot()
    }

    fn connected_tools_snapshot(&self) -> Option<Vec<McpTool>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let conn = state.connection.as_ref()?;
        if conn.service.is_closed() {
            return None;
        }
        Some(state.tools.clone())
    }

    /// Records a diagnostic once per `(agent, key)` for the current tool-list
    /// generation. Returns `true` if this caller should emit the log message.
    pub(crate) fn should_log_once(&self, agent: &str, key: &str) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .logged_diagnostics
            .insert((agent.to_owned(), key.to_owned()))
    }

    /// Returns the active connection, or connects on demand. Concurrent callers
    /// share one attempt, and after a failure everyone fails at once until the
    /// backoff has passed.
    pub(crate) async fn ensure_connected(&self) -> Result<Arc<ConnectedServer>, String> {
        if let Some(conn) = self.live_connection() {
            return Ok(conn);
        }

        let _guard = self.connect_lock.lock().await;
        if let Some(conn) = self.live_connection() {
            return Ok(conn);
        }

        let outage = self.outage();
        if outage.is_some_and(|o| Instant::now() < o.retry_at) {
            return Err(format!("MCP server `{}` is unavailable", self.name));
        }

        let result = self.connect_and_list().await;
        let next = result.is_err().then(|| {
            let backoff = outage.map_or(INITIAL_BACKOFF, |o| (o.backoff * 2).min(MAX_BACKOFF));
            Outage {
                backoff,
                retry_at: Instant::now() + backoff,
            }
        });
        self.state.lock().unwrap_or_else(|e| e.into_inner()).outage = next;
        result
    }

    fn outage(&self) -> Option<Outage> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).outage
    }

    /// Drops the cached connection if it matches `generation` and wakes the
    /// background reconnect loop.
    pub(crate) fn invalidate(&self, generation: u64) {
        let old = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state
                .connection
                .as_ref()
                .is_some_and(|c| c.generation == generation)
            {
                state.tools.clear();
                state.logged_diagnostics.clear();
                state.connection.take()
            } else {
                None
            }
        };
        drop(old);
        self.reconnect_notify.notify_one();
    }

    fn live_connection(&self) -> Option<Arc<ConnectedServer>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let conn = state.connection.as_ref()?;
        if conn.service.is_closed() {
            return None;
        }
        Some(Arc::clone(conn))
    }

    async fn connect_and_list(&self) -> Result<Arc<ConnectedServer>, String> {
        let mut config = StreamableHttpClientTransportConfig::with_uri(self.settings.url.as_str())
            .reinit_on_expired_session(false);
        config.max_concurrent_requests = MAX_CONCURRENT_POSTS;
        config.retry_config = Arc::new(NeverRetry::default());
        config.max_json_response_size = MAX_RESPONSE_BYTES;
        config.max_sse_event_size = MAX_RESPONSE_BYTES;
        if let Some(token) = &self.settings.token {
            config = config.auth_header(token.expose());
        }

        let transport = StreamableHttpClientTransport::from_config(config);
        let handler = McpClientHandler {
            list_changed: Arc::clone(&self.list_changed_notify),
        };
        let connect_timeout = self.settings.timeout.min(CONNECT_TIMEOUT_CAP);

        let service = tokio::time::timeout(connect_timeout, handler.serve(transport))
            .await
            .map_err(|_| format!("connect to MCP server `{}` timed out", self.name))?
            .map_err(|e| format!("failed to connect to MCP server `{}`: {e}", self.name))?;

        let tools = tokio::time::timeout(connect_timeout, service.list_all_tools())
            .await
            .map_err(|_| format!("tools/list on MCP server `{}` timed out", self.name))?
            .map_err(|e| format!("tools/list on MCP server `{}` failed: {e}", self.name))?;

        let conn = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.generation = state.generation.wrapping_add(1).max(1);
            let generation = state.generation;
            let conn = Arc::new(ConnectedServer {
                generation,
                service,
            });
            state.connection = Some(Arc::clone(&conn));
            state.tools = tools;
            state.logged_diagnostics.clear();
            conn
        };

        info!(server = %self.name, "connected to MCP tool server");
        Ok(conn)
    }

    async fn refresh_tools(&self) {
        let Some(conn) = self.live_connection() else {
            self.reconnect_notify.notify_one();
            return;
        };
        let timeout = self.settings.timeout.min(CONNECT_TIMEOUT_CAP);
        match tokio::time::timeout(timeout, conn.service.list_all_tools()).await {
            Ok(Ok(tools)) => {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if state
                    .connection
                    .as_ref()
                    .is_some_and(|c| c.generation == conn.generation)
                    && state.tools != tools
                {
                    state.tools = tools;
                    state.logged_diagnostics.clear();
                    info!(server = %self.name, "refreshed MCP tool list");
                }
            }
            Ok(Err(err)) => {
                warn!(server = %self.name, error = %err, "failed to refresh MCP tool list; reconnecting");
                self.invalidate(conn.generation);
            }
            // A long tool call can keep a server from answering. Its tools stay
            // offered, and the next refresh tries again.
            Err(_) => {
                debug!(server = %self.name, "refreshing MCP tool list timed out");
            }
        }
    }

    async fn background_loop(self: Arc<Self>) {
        let mut reported = false;
        while !self.shutdown.is_cancelled() {
            if let Err(err) = self.ensure_connected().await {
                let retry_at = self.outage().map_or_else(Instant::now, |o| o.retry_at);
                // Once per outage; the retries in between are only for debugging.
                if reported {
                    debug!(server = %self.name, error = %err, "MCP tool server still unavailable");
                } else {
                    warn!(server = %self.name, error = %err, "MCP tool server unavailable; retrying");
                    reported = true;
                }
                tokio::select! {
                    _ = self.shutdown.cancelled() => break,
                    _ = tokio::time::sleep_until(retry_at.max(Instant::now() + INITIAL_BACKOFF)) => {}
                }
                continue;
            }
            reported = false;

            tokio::select! {
                _ = self.shutdown.cancelled() => break,
                _ = self.list_changed_notify.notified() => self.refresh_tools().await,
                _ = tokio::time::sleep(self.refresh_interval) => self.refresh_tools().await,
                _ = self.reconnect_notify.notified() => {}
            }
        }

        // Clean shutdown: drop the connection so transport workers terminate.
        let conn = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.connection.take()
        };
        drop(conn);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::json;
    use testkit::FakeMcp;
    use tokio_util::sync::CancellationToken;

    use super::ServerManager;
    use crate::settings::ToolServerSettings;

    const REFRESH: Duration = Duration::from_millis(50);

    fn manager(mcp: &FakeMcp, shutdown: &CancellationToken) -> Arc<ServerManager> {
        let settings = ToolServerSettings {
            url: mcp.url().to_owned(),
            token: None,
            timeout: Duration::from_secs(5),
        };
        ServerManager::with_refresh_interval("s1".to_owned(), settings, REFRESH, shutdown.clone())
    }

    fn add(mcp: &FakeMcp, name: &str, description: &str) {
        mcp.tool(name, json!({ "type": "object" }))
            .description(description)
            .text("ok")
            .register();
    }

    /// Waits until the cached tools have these descriptions, sorted by tool name.
    async fn wait_for_tools(manager: &ServerManager, expected: &[(&str, &str)]) {
        let matches = async {
            loop {
                let mut tools: Vec<_> = manager
                    .cached_tools()
                    .await
                    .unwrap_or_default()
                    .iter()
                    .map(|t| {
                        let description = t.description.as_deref().unwrap_or_default();
                        (t.name.to_string(), description.to_owned())
                    })
                    .collect();
                tools.sort();
                if tools
                    .iter()
                    .map(|(n, d)| (n.as_str(), d.as_str()))
                    .eq(expected.iter().copied())
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), matches)
            .await
            .expect("the cached tool list should match the server");
    }

    #[tokio::test]
    async fn polling_finds_new_and_changed_tools_of_a_stateless_server() {
        let mcp = FakeMcp::start().await;
        add(&mcp, "a", "old");
        let shutdown = CancellationToken::new();
        let manager = manager(&mcp, &shutdown);
        wait_for_tools(&manager, &[("a", "old")]).await;

        // The server sends no notification and accepts requests on the old connection.
        add(&mcp, "a", "new");
        add(&mcp, "b", "added");
        wait_for_tools(&manager, &[("a", "new"), ("b", "added")]).await;

        add(&mcp, "c", "later");
        mcp.restart().await;
        wait_for_tools(&manager, &[("a", "new"), ("b", "added"), ("c", "later")]).await;
        shutdown.cancel();
    }

    #[tokio::test]
    async fn polling_repeats_diagnostics_only_after_a_change() {
        let mcp = FakeMcp::start().await;
        add(&mcp, "a", "");
        let shutdown = CancellationToken::new();
        let manager = manager(&mcp, &shutdown);
        wait_for_tools(&manager, &[("a", "")]).await;

        assert!(manager.should_log_once("bot", "missing:b"));
        tokio::time::sleep(REFRESH * 6).await;
        assert!(!manager.should_log_once("bot", "missing:b"));

        add(&mcp, "c", "");
        wait_for_tools(&manager, &[("a", ""), ("c", "")]).await;
        assert!(manager.should_log_once("bot", "missing:b"));
        shutdown.cancel();
    }
}
