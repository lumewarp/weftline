use std::ffi::OsString;
use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

const USAGE: &str = "\
Usage: weftline [--config PATH] [--check]

Options:
      --config PATH  Path to configuration YAML (default: $WEFTLINE_CONFIG or weftline.yaml)
      --check        Validate configuration and exit
  -h, --help         Print help
  -V, --version      Print version";

enum Action {
    Help,
    Version,
    Run { config: PathBuf, check: bool },
}

fn parse_args<I>(args: I) -> Result<Action, String>
where
    I: IntoIterator<Item = OsString>,
{
    let mut config: Option<PathBuf> = None;
    let mut check = false;
    let mut iter = args.into_iter().skip(1);

    while let Some(arg) = iter.next() {
        let Some(text) = arg.to_str() else {
            return Err(format!("unexpected argument: {}", arg.to_string_lossy()));
        };

        match text {
            "-h" | "--help" => return Ok(Action::Help),
            "-V" | "--version" => return Ok(Action::Version),
            "--check" => check = true,
            "--config" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--config requires a path".to_owned())?;
                if value.is_empty() {
                    return Err("--config requires a non-empty path".to_owned());
                }
                config = Some(PathBuf::from(value));
            }
            _ if text.starts_with("--config=") => {
                let value = &text["--config=".len()..];
                if value.is_empty() {
                    return Err("--config requires a non-empty path".to_owned());
                }
                config = Some(PathBuf::from(value));
            }
            _ => return Err(format!("unknown argument: {text}")),
        }
    }

    let config = config.unwrap_or_else(default_config_path);
    Ok(Action::Run { config, check })
}

fn default_config_path() -> PathBuf {
    std::env::var_os("WEFTLINE_CONFIG")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("weftline.yaml"))
}

fn init_tracing() {
    let mut filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    // Our tool client reports connection problems itself, once per outage. At level
    // trace, rmcp prints whole tool results.
    if !std::env::var("RUST_LOG").is_ok_and(|value| value.contains("rmcp")) {
        filter = filter.add_directive("rmcp=off".parse().expect("valid directive"));
    }
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .with_env_filter(filter)
        .init();
}

#[cfg(unix)]
async fn wait_for_signal(shutdown: CancellationToken) {
    use tokio::signal::unix::{SignalKind, signal};

    let mut sigterm = match signal(SignalKind::terminate()) {
        Ok(s) => s,
        Err(err) => {
            tracing::error!(error = %err, "failed to install SIGTERM handler");
            return;
        }
    };
    let mut sigint = match signal(SignalKind::interrupt()) {
        Ok(s) => s,
        Err(err) => {
            tracing::error!(error = %err, "failed to install SIGINT handler");
            return;
        }
    };

    tokio::select! {
        _ = sigterm.recv() => {
            tracing::info!("received SIGTERM, shutting down");
        }
        _ = sigint.recv() => {
            tracing::info!("received SIGINT, shutting down");
        }
    }
    shutdown.cancel();

    tokio::select! {
        _ = sigterm.recv() => {
            tracing::warn!("received second SIGTERM, exiting immediately");
        }
        _ = sigint.recv() => {
            tracing::warn!("received second SIGINT, exiting immediately");
        }
    }
    std::process::exit(1);
}

#[cfg(not(unix))]
async fn wait_for_signal(shutdown: CancellationToken) {
    if tokio::signal::ctrl_c().await.is_ok() {
        tracing::info!("received interrupt, shutting down");
        shutdown.cancel();
    }
    if tokio::signal::ctrl_c().await.is_ok() {
        tracing::warn!("received second interrupt, exiting immediately");
        std::process::exit(1);
    }
}

fn main() -> ExitCode {
    let action = match parse_args(std::env::args_os()) {
        Ok(action) => action,
        Err(err) => {
            eprintln!("error: {err}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    let (config_path, check) = match action {
        Action::Help => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Action::Version => {
            println!("weftline {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Action::Run { config, check } => (config, check),
    };

    let settings = match weftline::config::load(&config_path) {
        Ok(settings) => settings,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::from(2);
        }
    };

    if check {
        return ExitCode::SUCCESS;
    }

    init_tracing();

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("error: cannot start async runtime: {err}");
            return ExitCode::from(1);
        }
    };

    runtime.block_on(async move {
        let shutdown = CancellationToken::new();
        let signal_task = tokio::spawn(wait_for_signal(shutdown.clone()));

        let res = weftline::app::run(settings, shutdown, |addr| {
            println!("listening on http://{addr}");
            let _ = std::io::stdout().flush();
        })
        .await;

        signal_task.abort();

        match res {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("error: {err}");
                ExitCode::from(1)
            }
        }
    })
}
