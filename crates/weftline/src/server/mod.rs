//! HTTP and WebSocket surface for plugins.

mod auth;
mod connection;
mod hub;
mod subscription;
mod validate;
mod ws;

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::{DefaultBodyLimit, FromRequest, Request, State, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode, header::CONTENT_TYPE};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::ports::{CoreApi, DeltaSender, Store};
use crate::settings::Settings;
use crate::types::{MAX_TOOL_IMAGE_BYTES, canonical_image_mime, matches_image_signature};

pub use hub::PluginHub;

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_WRITE_BUFFER_BYTES: usize = 256 * 1024;

/// Dependencies needed to serve plugin HTTP and WebSocket endpoints.
pub struct ServerDeps {
    pub settings: Arc<Settings>,
    pub api: Arc<dyn CoreApi>,
    /// Used only for events, subscriptions, and `watch_cursor`.
    pub store: Arc<dyn Store>,
    pub hub: Arc<PluginHub>,
    pub deltas: DeltaSender,
}

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) settings: Arc<Settings>,
    pub(crate) api: Arc<dyn CoreApi>,
    pub(crate) store: Arc<dyn Store>,
    pub(crate) hub: Arc<PluginHub>,
    pub(crate) deltas: DeltaSender,
    pub(crate) cancel: CancellationToken,
    pub(crate) tracker: TaskTracker,
}

/// Serves `/plugin/v1`, `POST /v1/runs`, `POST /v1/blobs`, and `GET /healthz`
/// until `cancel` fires, then closes every open WebSocket connection and returns
/// once all are gone or after 5 seconds.
pub async fn serve(
    listener: TcpListener,
    deps: ServerDeps,
    cancel: CancellationToken,
) -> std::io::Result<()> {
    let max_body = deps.settings.server.max_message_bytes;
    let tracker = TaskTracker::new();
    let state = AppState {
        settings: deps.settings,
        api: deps.api,
        store: deps.store,
        hub: deps.hub,
        deltas: deps.deltas,
        cancel: cancel.clone(),
        tracker: tracker.clone(),
    };

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/plugin/v1", get(plugin_ws))
        .route(
            "/v1/runs",
            post(post_runs).layer(DefaultBodyLimit::max(max_body)),
        )
        .route(
            "/v1/blobs",
            post(post_blobs).layer(DefaultBodyLimit::max(MAX_TOOL_IMAGE_BYTES)),
        )
        .with_state(state);

    let shutdown = cancel.clone();
    let served = async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                shutdown.cancelled().await;
            })
            .await?;
        tracker.close();
        tracker.wait().await;
        Ok(())
    };
    // The deadline covers plain HTTP too: a half-sent request must not block exit.
    let deadline = async {
        cancel.cancelled().await;
        tokio::time::sleep(SHUTDOWN_DRAIN_TIMEOUT).await;
    };
    tokio::select! {
        result = served => result,
        () = deadline => Ok(()),
    }
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn plugin_ws(
    State(state): State<AppState>,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    let Some(plugin_name) = auth::authenticate(&state.settings, &headers) else {
        tracing::warn!("plugin connection refused: missing or unknown token");
        return validate::http_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid bearer token",
        );
    };

    let ws = match ws {
        Ok(ws) => ws,
        Err(rej) => return rej.into_response(),
    };

    let max_msg = state.settings.server.max_message_bytes;
    let max_write_buf = max_msg.saturating_mul(4).max(MIN_WRITE_BUFFER_BYTES);
    let tracker = state.tracker.clone();

    ws.max_message_size(max_msg)
        .max_frame_size(max_msg)
        .max_write_buffer_size(max_write_buf)
        .on_upgrade(move |socket| {
            tracker.track_future(connection::handle_ws(socket, plugin_name, state))
        })
}

async fn post_runs(State(state): State<AppState>, request: Request) -> Response {
    let Some(plugin_name) = auth::authenticate(&state.settings, request.headers()) else {
        tracing::warn!("POST /v1/runs refused: missing or unknown token");
        return validate::http_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid bearer token",
        );
    };

    let Some(plugin_settings) = state.settings.plugins.get(&plugin_name) else {
        return validate::http_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid bearer token",
        );
    };

    if !plugin_settings.can_trigger {
        return validate::http_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("plugin '{plugin_name}' lacks 'trigger' permission"),
        );
    }

    // Only now read the body: nobody without a token makes core buffer it.
    let bytes = match Bytes::from_request(request, &()).await {
        Ok(b) => b,
        Err(BytesRejection::FailedToBufferBody(
            axum::extract::rejection::FailedToBufferBody::LengthLimitError(_),
        )) => {
            return validate::http_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid",
                "request body exceeds max_message_bytes",
            );
        }
        Err(err) => {
            return validate::http_error(
                StatusCode::BAD_REQUEST,
                "invalid",
                format!("failed to read request body: {err}"),
            );
        }
    };

    let raw: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(err) => {
            return validate::http_error(
                StatusCode::BAD_REQUEST,
                "invalid",
                format!("invalid JSON body: {err}"),
            );
        }
    };

    let new_run = match validate::parse_and_validate_new_run(
        &plugin_name,
        plugin_settings,
        &state.settings,
        raw,
    ) {
        Ok(run) => run,
        Err(err) => return err.into_http_response(),
    };

    match state.api.start_run(new_run).await {
        Ok(accepted) => {
            let status = if accepted.duplicate || accepted.steered == Some(true) {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            (status, Json(accepted)).into_response()
        }
        Err(err) => validate::api_error_to_http(err),
    }
}

async fn post_blobs(State(state): State<AppState>, request: Request) -> Response {
    let Some(plugin_name) = auth::authenticate(&state.settings, request.headers()) else {
        tracing::warn!("POST /v1/blobs refused: missing or unknown token");
        return validate::http_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid bearer token",
        );
    };

    let Some(plugin_settings) = state.settings.plugins.get(&plugin_name) else {
        return validate::http_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid bearer token",
        );
    };

    if !plugin_settings.can_trigger {
        return validate::http_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("plugin '{plugin_name}' lacks 'trigger' permission"),
        );
    }

    let content_type = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    // Only now read the body: nobody without a token makes core buffer it.
    let bytes = match Bytes::from_request(request, &()).await {
        Ok(b) => b,
        Err(BytesRejection::FailedToBufferBody(
            axum::extract::rejection::FailedToBufferBody::LengthLimitError(_),
        )) => {
            return validate::http_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid",
                "image exceeds 5 MiB limit",
            );
        }
        Err(err) => {
            return validate::http_error(
                StatusCode::BAD_REQUEST,
                "invalid",
                format!("failed to read request body: {err}"),
            );
        }
    };

    let Some(mime_type) = content_type.as_deref().and_then(canonical_image_mime) else {
        return validate::http_error(
            StatusCode::BAD_REQUEST,
            "invalid",
            "Content-Type must be image/png, image/jpeg, or image/webp",
        );
    };

    if bytes.is_empty() {
        return validate::http_error(
            StatusCode::BAD_REQUEST,
            "invalid",
            "image body must not be empty",
        );
    }

    if !matches_image_signature(mime_type, &bytes) {
        return validate::http_error(
            StatusCode::BAD_REQUEST,
            "invalid",
            format!("image bytes do not match declared Content-Type '{mime_type}'"),
        );
    }

    match state
        .api
        .upload_blob(&plugin_name, mime_type, bytes.to_vec())
        .await
    {
        Ok(meta) => (StatusCode::CREATED, Json(meta)).into_response(),
        Err(err) => validate::api_error_to_http(err),
    }
}
