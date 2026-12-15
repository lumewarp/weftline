//! Per-connection JSON-RPC 2.0 handler and lifecycle.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::ws::WebSocket;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::ports::{OpenSubscription, StoreError, to_value};
use crate::rpc::{Handler, Limits, Peer, RpcError, connection};
use crate::settings::PluginSettings;
use crate::types::{Cursor, HookDecision, HookId, HookPoint, RunId, SessionKey, SubscribeFrom};

use super::AppState;
use super::hub::ConnId;
use super::subscription::parse_filter;
use super::validate::{api_error_to_rpc, parse_and_validate_new_run, validate_identifier};
use super::ws::WsTransport;

const INITIALIZE_TIMEOUT: Duration = Duration::from_secs(10);
const PROTOCOL_VERSION: u32 = 1;

struct DisconnectGuard {
    state: AppState,
    conn_id: ConnId,
    conn_stop: CancellationToken,
}

impl Drop for DisconnectGuard {
    fn drop(&mut self) {
        self.conn_stop.cancel();
        self.state.hub.disconnect(self.conn_id);
    }
}

pub(crate) async fn handle_ws(socket: WebSocket, plugin_name: String, state: AppState) {
    let conn_id = state.hub.alloc_conn_id();
    let conn_stop = state.cancel.child_token();
    let _guard = DisconnectGuard {
        state: state.clone(),
        conn_id,
        conn_stop: conn_stop.clone(),
    };

    let Some(plugin_settings) = state.settings.plugins.get(&plugin_name).cloned() else {
        return;
    };
    let plugin = plugin_name.clone();

    let initialized_notify = Arc::new(Notify::new());
    let handler = Arc::new(PluginHandler {
        plugin_name,
        plugin_settings,
        conn_id,
        conn_stop: conn_stop.clone(),
        state: state.clone(),
        initialized: AtomicBool::new(false),
        initialized_notify: Arc::clone(&initialized_notify),
    });

    let transport = WsTransport::new(socket, state.cancel.clone());
    let (peer, conn) = connection(transport, handler, Limits::default(), state.cancel.clone());

    // Enforce 10 s initialize deadline.
    let init_peer = peer.clone();
    let init_cancel = conn_stop.clone();
    let init_timer = tokio::spawn(async move {
        tokio::select! {
            _ = initialized_notify.notified() => {}
            _ = init_cancel.cancelled() => {}
            _ = tokio::time::sleep(INITIALIZE_TIMEOUT) => {
                init_peer.close();
            }
        }
    });

    let reason = conn.run().await;
    tracing::info!(%plugin, ?reason, "plugin disconnected");
    init_timer.abort();
}

struct PluginHandler {
    plugin_name: String,
    plugin_settings: PluginSettings,
    conn_id: ConnId,
    conn_stop: CancellationToken,
    state: AppState,
    initialized: AtomicBool,
    initialized_notify: Arc<Notify>,
}

#[derive(Deserialize)]
struct InitializeParams {
    versions: Vec<u32>,
    #[serde(default)]
    hooks: Vec<String>,
    #[serde(default)]
    #[allow(dead_code)]
    software: Option<String>,
}

#[derive(Deserialize)]
struct HookReadParams {
    hook_id: String,
    #[serde(default)]
    after: Option<String>,
}

#[derive(Deserialize)]
struct RunIdParams {
    run_id: String,
}

#[derive(Deserialize)]
struct SessionResetParams {
    session: String,
}

#[derive(Deserialize)]
struct SubscribeParams {
    name: String,
    #[serde(default)]
    filter: Option<Value>,
    #[serde(default)]
    from: Option<String>,
}

#[derive(Deserialize)]
struct AckParams {
    name: String,
    cursor: Cursor,
}

#[derive(Deserialize)]
struct UnsubscribeParams {
    name: String,
}

#[derive(Deserialize)]
struct HookResolveParams {
    hook_id: String,
    action: String,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    by: Option<String>,
}

#[async_trait]
impl Handler for PluginHandler {
    async fn request(&self, peer: &Peer, method: &str, params: Value) -> Result<Value, RpcError> {
        if !self.initialized.load(Ordering::Acquire) {
            if method != "initialize" {
                return Err(
                    RpcError::protocol("invalid", "first request must be initialize").and_close(),
                );
            }
            let result = self.handle_initialize(peer, params).await;
            if let Err(err) = &result {
                tracing::warn!(plugin = %self.plugin_name, error = ?err.message, "plugin refused");
            }
            return result;
        }

        let result = match method {
            "initialize" => Err(RpcError::protocol(
                "invalid",
                "connection is already initialized",
            )),
            "run.start" => self.handle_run_start(params).await,
            "run.cancel" => self.handle_run_cancel(params).await,
            "run.get" => self.handle_run_get(params).await,
            "session.reset" => self.handle_session_reset(params).await,
            "events.subscribe" => self.handle_subscribe(peer, params).await,
            "events.ack" => self.handle_ack(params).await,
            "events.unsubscribe" => self.handle_unsubscribe(params).await,
            "hook.resolve" => self.handle_hook_resolve(params).await,
            "hook.read" => self.handle_hook_read(params).await,
            _ => Err(RpcError::method_not_found(format!(
                "unknown method '{method}'"
            ))),
        };
        if let Err(err) = &result {
            tracing::warn!(
                plugin = %self.plugin_name,
                ?method,
                // Not the message: it may quote what the plugin sent.
                code = err.code,
                reason = err.protocol_code(),
                "plugin request refused"
            );
        }
        result
    }

    async fn notification(&self, peer: &Peer, method: &str, _params: Value) {
        if !self.initialized.load(Ordering::Acquire) {
            peer.close();
            return;
        }
        tracing::debug!(
            plugin = %self.plugin_name,
            method = ?method,
            "ignoring client notification"
        );
    }
}

impl PluginHandler {
    async fn handle_initialize(&self, peer: &Peer, params: Value) -> Result<Value, RpcError> {
        let parsed: InitializeParams = serde_json::from_value(params).map_err(|e| {
            RpcError::invalid_params(format!("invalid initialize params: {e}")).and_close()
        })?;

        if !parsed.versions.contains(&PROTOCOL_VERSION) {
            return Err(RpcError::protocol(
                "unsupported_version",
                "no supported protocol version in common; supported: [1]",
            )
            .and_close());
        }

        let mut hook_points = BTreeSet::new();
        for raw_hook in &parsed.hooks {
            let point = match raw_hook.as_str() {
                "run.before" => HookPoint::RunBefore,
                "model.before" => HookPoint::ModelBefore,
                "tool.before" => HookPoint::ToolBefore,
                other => {
                    return Err(RpcError::protocol(
                        "invalid",
                        format!("unknown hook point '{other}'"),
                    )
                    .and_close());
                }
            };
            if !self.plugin_settings.hooks.contains(&point) {
                return Err(RpcError::protocol(
                    "forbidden",
                    format!(
                        "plugin '{}' is not permitted to register hook '{raw_hook}'",
                        self.plugin_name
                    ),
                )
                .and_close());
            }
            hook_points.insert(point);
        }

        self.state
            .hub
            .register_hooks(&self.plugin_name, self.conn_id, peer, &hook_points)
            .await;

        tracing::info!(plugin = %self.plugin_name, hooks = ?hook_points, "plugin connected");
        self.initialized.store(true, Ordering::Release);
        // `notify_one` keeps the signal if the timer task has not been polled yet.
        self.initialized_notify.notify_one();

        let mut permissions = Vec::new();
        if self.plugin_settings.can_trigger {
            permissions.push("trigger".to_owned());
        }
        if self.plugin_settings.can_subscribe {
            permissions.push("subscribe".to_owned());
        }
        for point in &self.plugin_settings.hooks {
            let name = match point {
                HookPoint::RunBefore => "hook:run.before",
                HookPoint::ModelBefore => "hook:model.before",
                HookPoint::ToolBefore => "hook:tool.before",
            };
            permissions.push(name.to_owned());
        }

        let agents: Vec<&String> = self.plugin_settings.agents.iter().collect();
        let observe: Vec<&String> = self.plugin_settings.observe.iter().collect();

        Ok(json!({
            "version": PROTOCOL_VERSION,
            "plugin": self.plugin_name,
            "agents": agents,
            "observe": observe,
            "permissions": permissions,
        }))
    }

    fn require_trigger(&self) -> Result<(), RpcError> {
        if self.plugin_settings.can_trigger {
            Ok(())
        } else {
            Err(RpcError::protocol(
                "forbidden",
                format!("plugin '{}' lacks 'trigger' permission", self.plugin_name),
            ))
        }
    }

    fn require_subscribe(&self) -> Result<(), RpcError> {
        if self.plugin_settings.can_subscribe {
            Ok(())
        } else {
            Err(RpcError::protocol(
                "forbidden",
                format!("plugin '{}' lacks 'subscribe' permission", self.plugin_name),
            ))
        }
    }

    fn require_any_hook(&self) -> Result<(), RpcError> {
        if !self.plugin_settings.hooks.is_empty() {
            Ok(())
        } else {
            Err(RpcError::protocol(
                "forbidden",
                format!("plugin '{}' lacks any hook permission", self.plugin_name),
            ))
        }
    }

    async fn handle_run_start(&self, params: Value) -> Result<Value, RpcError> {
        self.require_trigger()?;
        let new_run = parse_and_validate_new_run(
            &self.plugin_name,
            &self.plugin_settings,
            &self.state.settings,
            params,
        )
        .map_err(|e| e.into_rpc_error())?;

        let accepted = self
            .state
            .api
            .start_run(new_run)
            .await
            .map_err(api_error_to_rpc)?;
        Ok(to_value(&accepted))
    }

    async fn handle_run_cancel(&self, params: Value) -> Result<Value, RpcError> {
        self.require_trigger()?;
        let parsed: RunIdParams = serde_json::from_value(params)
            .map_err(|e| RpcError::invalid_params(format!("invalid run.cancel params: {e}")))?;
        let run_id = RunId(parsed.run_id);
        let status = self
            .state
            .api
            .cancel_run(&self.plugin_name, &run_id)
            .await
            .map_err(api_error_to_rpc)?;
        Ok(json!({
            "run_id": run_id,
            "status": status,
        }))
    }

    async fn handle_run_get(&self, params: Value) -> Result<Value, RpcError> {
        self.require_trigger()?;
        let parsed: RunIdParams = serde_json::from_value(params)
            .map_err(|e| RpcError::invalid_params(format!("invalid run.get params: {e}")))?;
        let run_id = RunId(parsed.run_id);
        let view = self
            .state
            .api
            .get_run(&self.plugin_name, &run_id)
            .await
            .map_err(api_error_to_rpc)?;
        Ok(to_value(&view))
    }

    async fn handle_session_reset(&self, params: Value) -> Result<Value, RpcError> {
        self.require_trigger()?;
        let parsed: SessionResetParams = serde_json::from_value(params)
            .map_err(|e| RpcError::invalid_params(format!("invalid session.reset params: {e}")))?;
        validate_identifier("session", &parsed.session).map_err(|e| e.into_rpc_error())?;
        let key = SessionKey {
            plugin: self.plugin_name.clone(),
            name: parsed.session,
        };
        self.state
            .api
            .reset_session(&key)
            .await
            .map_err(api_error_to_rpc)?;
        Ok(json!({}))
    }

    async fn handle_subscribe(&self, peer: &Peer, params: Value) -> Result<Value, RpcError> {
        self.require_subscribe()?;
        let parsed: SubscribeParams = serde_json::from_value(params).map_err(|e| {
            RpcError::invalid_params(format!("invalid events.subscribe params: {e}"))
        })?;
        validate_identifier("name", &parsed.name).map_err(|e| e.into_rpc_error())?;

        let from = match parsed.from.as_deref() {
            None | Some("now") => SubscribeFrom::Now,
            Some("earliest") => SubscribeFrom::Earliest,
            Some(other) => {
                return Err(RpcError::protocol(
                    "invalid",
                    format!("invalid from value '{other}': expected 'now' or 'earliest'"),
                ));
            }
        };

        let filter =
            parse_filter(&self.plugin_settings, parsed.filter).map_err(|e| e.into_rpc_error())?;

        let opened = self
            .state
            .store
            .open_subscription(&self.plugin_name, &parsed.name, &filter.canonical, from)
            .await
            .map_err(|err| {
                tracing::error!(plugin = %self.plugin_name, error = %err, "open_subscription failed");
                RpcError::protocol("internal", "internal error")
            })?;

        let acked = match opened {
            OpenSubscription::Open { acked } => acked,
            OpenSubscription::Conflict => {
                return Err(RpcError::protocol(
                    "conflict",
                    format!(
                        "subscription '{}' already exists with a different filter",
                        parsed.name
                    ),
                ));
            }
        };

        let started = self
            .state
            .hub
            .start_subscription(
                &self.plugin_name,
                &parsed.name,
                self.conn_id,
                &self.conn_stop,
                peer.clone(),
                filter,
                acked,
                Arc::clone(&self.state.store),
                self.state.deltas.clone(),
            )
            .await;

        if !started {
            return Err(RpcError::protocol("internal", "connection closed"));
        }

        tracing::info!(
            plugin = %self.plugin_name,
            subscription = %parsed.name,
            from_cursor = acked,
            "subscribed"
        );
        Ok(json!({
            "name": parsed.name,
            "cursor": acked,
        }))
    }

    async fn handle_ack(&self, params: Value) -> Result<Value, RpcError> {
        self.require_subscribe()?;
        let parsed: AckParams = serde_json::from_value(params)
            .map_err(|e| RpcError::invalid_params(format!("invalid events.ack params: {e}")))?;

        let Some(last_sent) =
            self.state
                .hub
                .subscription_last_sent(&self.plugin_name, &parsed.name, self.conn_id)
        else {
            return Err(RpcError::protocol(
                "not_found",
                format!(
                    "subscription '{}' is not active on this connection",
                    parsed.name
                ),
            ));
        };

        if parsed.cursor > last_sent {
            return Err(RpcError::protocol(
                "invalid",
                format!(
                    "ack cursor {} exceeds last sent cursor {}",
                    parsed.cursor, last_sent
                ),
            ));
        }

        self.state
            .store
            .ack(&self.plugin_name, &parsed.name, parsed.cursor)
            .await
            .map_err(|err| match err {
                StoreError::NotFound => RpcError::protocol(
                    "not_found",
                    format!("subscription '{}' not found", parsed.name),
                ),
                other => {
                    tracing::error!(plugin = %self.plugin_name, error = %other, "ack failed");
                    RpcError::protocol("internal", "internal error")
                }
            })?;

        Ok(json!({}))
    }

    async fn handle_unsubscribe(&self, params: Value) -> Result<Value, RpcError> {
        self.require_subscribe()?;
        let parsed: UnsubscribeParams = serde_json::from_value(params).map_err(|e| {
            RpcError::invalid_params(format!("invalid events.unsubscribe params: {e}"))
        })?;

        self.state
            .hub
            .stop_subscription(&self.plugin_name, &parsed.name)
            .await;

        self.state
            .store
            .delete_subscription(&self.plugin_name, &parsed.name)
            .await
            .map_err(|err| match err {
                StoreError::NotFound => RpcError::protocol(
                    "not_found",
                    format!("subscription '{}' not found", parsed.name),
                ),
                other => {
                    tracing::error!(plugin = %self.plugin_name, error = %other, "delete_subscription failed");
                    RpcError::protocol("internal", "internal error")
                }
            })?;

        Ok(json!({}))
    }

    async fn handle_hook_resolve(&self, params: Value) -> Result<Value, RpcError> {
        self.require_any_hook()?;
        let parsed: HookResolveParams = serde_json::from_value(params)
            .map_err(|e| RpcError::invalid_params(format!("invalid hook.resolve params: {e}")))?;

        let decision = match parsed.action.as_str() {
            "continue" => HookDecision::Continue,
            "block" => HookDecision::Block {
                reason: parsed.reason,
            },
            other => {
                return Err(RpcError::protocol(
                    "invalid",
                    format!(
                        "invalid hook.resolve action '{other}': expected 'continue' or 'block'"
                    ),
                ));
            }
        };

        self.state
            .api
            .resolve_hook(
                &self.plugin_name,
                &HookId(parsed.hook_id),
                decision,
                parsed.by,
            )
            .await
            .map_err(api_error_to_rpc)?;

        Ok(json!({}))
    }

    async fn handle_hook_read(&self, params: Value) -> Result<Value, RpcError> {
        let parsed: HookReadParams = serde_json::from_value(params)
            .map_err(|e| RpcError::invalid_params(format!("invalid hook.read params: {e}")))?;

        let page = self
            .state
            .api
            .read_hook(
                &self.plugin_name,
                &HookId(parsed.hook_id),
                parsed.after.as_deref(),
                self.state.settings.server.max_message_bytes,
            )
            .await
            .map_err(api_error_to_rpc)?;

        Ok(to_value(&page))
    }
}
