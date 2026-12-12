//! Builds every module from the settings and runs them until shutdown.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::engine::{Engine, EngineDeps};
use crate::hooks::Hooks;
use crate::llm::OpenAiClient;
use crate::ports::{
    CoreApi, HookRunner, LlmClient, LlmError, PluginLink, RunExecutor, Scheduler, Store,
    StoreError, ToolProvider,
};
use crate::scheduler::FairScheduler;
use crate::server::{PluginHub, ServerDeps, serve};
use crate::settings::Settings;
use crate::store::SqliteStore;
use crate::tools::McpTools;

const DELTA_CHANNEL_CAPACITY: usize = 1024;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("cannot open database at {path}: {source}")]
    OpenStore {
        path: PathBuf,
        #[source]
        source: StoreError,
    },
    #[error("cannot build LLM client: {0}")]
    BuildLlm(#[source] LlmError),
    #[error("cannot bind listener on {addr}: {source}")]
    BindListener {
        addr: String,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot determine listener address: {0}")]
    LocalAddr(#[source] std::io::Error),
    #[error("cannot recover unfinished runs: {0}")]
    Recover(#[source] StoreError),
    #[error("server failed: {0}")]
    Server(#[source] std::io::Error),
    #[error("server exited unexpectedly")]
    ServerExited,
    #[error("server task panicked: {0}")]
    ServerPanicked(String),
    #[error("expiry loop exited unexpectedly")]
    ExpiryExited,
    #[error("expiry loop panicked: {0}")]
    ExpiryPanicked(String),
}

/// Wires all modules from `settings` and runs until `shutdown` is cancelled or
/// a fatal error occurs.
///
/// `on_ready` is called once the store is open, recovery has completed, the
/// scheduler is started, and the HTTP/WebSocket server is bound and serving.
pub async fn run(
    settings: Settings,
    shutdown: CancellationToken,
    on_ready: impl FnOnce(SocketAddr),
) -> Result<(), AppError> {
    let db_path = settings.server.database.clone();
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        database = %db_path.display(),
        agents = settings.agents.len(),
        plugins = settings.plugins.len(),
        tool_servers = settings.tools.len(),
        "starting"
    );
    for (name, model) in &settings.models {
        tracing::info!(%name, model = %model.model, has_key = model.api_key.is_some(), "model");
    }
    let store =
        Arc::new(
            SqliteStore::open(&db_path)
                .await
                .map_err(|source| AppError::OpenStore {
                    path: db_path,
                    source,
                })?,
        );

    let settings = Arc::new(settings);
    let llm: Arc<dyn LlmClient> =
        Arc::new(OpenAiClient::new(settings.models.clone()).map_err(AppError::BuildLlm)?);
    let tools = Arc::new(McpTools::new(
        &settings.tools,
        &settings.agents,
        settings.server.cancel_grace,
    ));
    let hub = PluginHub::new();
    let hooks: Arc<dyn HookRunner> = Arc::new(Hooks::new(
        Arc::clone(&settings),
        Arc::clone(&store) as Arc<dyn Store>,
        Arc::clone(&hub) as Arc<dyn PluginLink>,
    ));
    let scheduler = FairScheduler::new(&settings.limits);
    let (deltas, _) = broadcast::channel(DELTA_CHANNEL_CAPACITY);

    let engine = Engine::new(EngineDeps {
        settings: Arc::clone(&settings),
        store: Arc::clone(&store) as Arc<dyn Store>,
        llm,
        tools: Arc::clone(&tools) as Arc<dyn ToolProvider>,
        hooks,
        scheduler: Arc::clone(&scheduler) as Arc<dyn Scheduler>,
        deltas: deltas.clone(),
    });

    let listener = TcpListener::bind(&settings.server.listen)
        .await
        .map_err(|source| AppError::BindListener {
            addr: settings.server.listen.clone(),
            source,
        })?;
    let local_addr = listener.local_addr().map_err(AppError::LocalAddr)?;

    engine.recover().await.map_err(AppError::Recover)?;
    scheduler.start(Arc::clone(&engine) as Arc<dyn RunExecutor>);

    let bg_cancel = CancellationToken::new();
    let server_deps = ServerDeps {
        settings: Arc::clone(&settings),
        api: Arc::clone(&engine) as Arc<dyn CoreApi>,
        store: Arc::clone(&store) as Arc<dyn Store>,
        hub,
        deltas,
    };

    let mut server_task = tokio::spawn(serve(listener, server_deps, bg_cancel.clone()));
    let mut expiry_task = tokio::spawn({
        let engine = Arc::clone(&engine);
        let cancel = bg_cancel.clone();
        async move {
            engine.run_expiry(cancel).await;
        }
    });

    on_ready(local_addr);

    let grace = settings.server.cancel_grace;
    enum Outcome {
        Shutdown,
        ServerEnded(Result<std::io::Result<()>, tokio::task::JoinError>),
        ExpiryEnded(Result<(), tokio::task::JoinError>),
    }

    let outcome = tokio::select! {
        () = shutdown.cancelled() => Outcome::Shutdown,
        res = &mut server_task => Outcome::ServerEnded(res),
        res = &mut expiry_task => Outcome::ExpiryEnded(res),
    };

    let result = match outcome {
        Outcome::Shutdown => {
            // 1. Drain executing runs while plugins remain connected.
            scheduler.shutdown(grace).await;
            // 2. Stop the HTTP/WebSocket server and expiry loop and wait for both.
            bg_cancel.cancel();
            let server_res = server_task.await;
            let expiry_res = expiry_task.await;
            check_server_shutdown(server_res).and_then(|()| check_expiry_shutdown(expiry_res))
        }
        Outcome::ServerEnded(server_res) => {
            let err = server_fatal(server_res);
            tracing::error!(error = %err, "server ended unexpectedly; shutting down");
            scheduler.shutdown(grace).await;
            bg_cancel.cancel();
            let _ = expiry_task.await;
            Err(err)
        }
        Outcome::ExpiryEnded(expiry_res) => {
            let err = expiry_fatal(expiry_res);
            tracing::error!(error = %err, "expiry loop ended unexpectedly; shutting down");
            scheduler.shutdown(grace).await;
            bg_cancel.cancel();
            let _ = server_task.await;
            Err(err)
        }
    };

    // 3. Drop our MCP tools handle; `McpTools` has no explicit shutdown method.
    drop(tools);
    tracing::info!("stopped");

    result
}

fn check_server_shutdown(
    res: Result<std::io::Result<()>, tokio::task::JoinError>,
) -> Result<(), AppError> {
    match res {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(AppError::Server(err)),
        Err(err) => Err(AppError::ServerPanicked(err.to_string())),
    }
}

fn check_expiry_shutdown(res: Result<(), tokio::task::JoinError>) -> Result<(), AppError> {
    match res {
        Ok(()) => Ok(()),
        Err(err) => Err(AppError::ExpiryPanicked(err.to_string())),
    }
}

fn server_fatal(res: Result<std::io::Result<()>, tokio::task::JoinError>) -> AppError {
    match res {
        Ok(Ok(())) => AppError::ServerExited,
        Ok(Err(err)) => AppError::Server(err),
        Err(err) => AppError::ServerPanicked(err.to_string()),
    }
}

fn expiry_fatal(res: Result<(), tokio::task::JoinError>) -> AppError {
    match res {
        Ok(()) => AppError::ExpiryExited,
        Err(err) => AppError::ExpiryPanicked(err.to_string()),
    }
}
