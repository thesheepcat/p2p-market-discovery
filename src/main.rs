//! `p2p-market-discovery`: runs a maker-announcement node and serves its APIs: gRPC on a Unix socket and, when
//! enabled, JSON-RPC on a loopback port.

use std::path::PathBuf;

use anyhow::Context;
use clap::Parser;
use discovery_node::config::{LogFormat, expand_home};
use discovery_node::{Config, Node};
use p2p_market_discovery::jsonrpc::JsonRpcServer;

#[derive(Parser, Debug)]
#[command(version, about = "P2P node propagating market-maker online announcements (daemon)")]
struct Args {
    /// Path of the TOML configuration file.
    #[arg(short, long, default_value = "node.toml")]
    config: PathBuf,
}

fn init_logging(config: &Config) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&config.log.level));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    match config.log.format {
        LogFormat::Json => builder.json().init(),
        LogFormat::Text => builder.init(),
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = Config::load(&args.config).with_context(|| format!("loading {}", args.config.display()))?;
    init_logging(&config);

    let data_dir = expand_home(&config.data_dir);
    let socket = config.api_socket_path();
    let jsonrpc_listen = config.resolve().context("checking configuration")?.jsonrpc_listen;
    let allowed_origins = config.jsonrpc.allowed_origins.clone();
    let require_cookie = config.api.require_cookie;
    let (node, handle) = Node::start(config).await.context("starting node")?;
    let cookie = p2p_market_discovery::write_cookie(&data_dir).context("writing cookie")?;
    let cookie = if require_cookie {
        Some(cookie)
    } else {
        tracing::warn!("api.require_cookie = false: the gRPC and JSON-RPC APIs accept requests without the cookie");
        None
    };

    let jsonrpc = match jsonrpc_listen {
        Some(addr) => Some(
            JsonRpcServer::start(handle.clone(), addr, cookie.clone(), allowed_origins)
                .await
                .with_context(|| format!("JSON-RPC API on {addr}"))?,
        ),
        None => None,
    };
    let served = p2p_market_discovery::serve(handle, &socket, cookie, shutdown_signal()).await;
    tracing::info!("shutting down");
    if let Some(server) = jsonrpc {
        server.stop().await;
    }
    let _ = std::fs::remove_file(data_dir.join(p2p_market_discovery::COOKIE_FILE));
    node.shutdown().await.context("stopping node")?;
    served.with_context(|| format!("API on {}", socket.display()))
}
