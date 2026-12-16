//! `p2p-market-announcer`: announces a market maker as online through a p2p-market-discovery
//! daemon, so the maker's own swap daemon stays off the peer-to-peer network.

use std::path::PathBuf;

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use discovery_node::{KeyType, MakerSigningKey};
use p2p_market_announcer::config::LogFormat;
use p2p_market_announcer::{Announcer, Config, DiscoveryClient, check_daemon};

#[derive(Parser, Debug)]
#[command(version, about = "Keeps a market maker announced as online on the p2p-market-discovery network")]
struct Args {
    /// Path of the TOML configuration file.
    #[arg(short, long, default_value = "announcer.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Announce the maker until stopped (the default).
    Run,
    /// Check the configuration and the daemon, print what would be announced, publish nothing.
    Check,
    /// Print a new random maker key, ready to paste into the [maker] section.
    GenerateKey {
        #[arg(long, value_enum, default_value_t = KeyArg::Secp256k1)]
        key_type: KeyArg,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum KeyArg {
    Secp256k1,
    Ed25519,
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

fn generate_key(key_type: KeyArg) {
    let (name, secret, key) = loop {
        let secret: [u8; 32] = rand::random();
        match key_type {
            KeyArg::Ed25519 => break ("ed25519", secret, MakerSigningKey::ed25519_from_bytes(&secret)),
            KeyArg::Secp256k1 => {
                if let Ok(k) = MakerSigningKey::secp256k1_from_bytes(&secret) {
                    break ("secp256k1", secret, k);
                }
            }
        }
    };
    println!("key_type       = \"{name}\"");
    println!("secret_key_hex = \"{}\"", hex::encode(secret));
    println!("# maker public key: {}", key.maker_id().pubkey_hex());
}

async fn check(config: &Config) -> anyhow::Result<()> {
    let announcer = Announcer::from_config(config)?;
    let id = announcer.maker_id();
    println!("maker key      {} ({})", id.pubkey_hex(), if id.key_type == KeyType::Ed25519 { "ed25519" } else { "secp256k1" });
    let t = config.template()?;
    let dirs: Vec<String> = t.directions.iter().map(|d| d.to_string()).collect();
    println!("swap types     {} (announced as {})", config.maker.swap_types.join(", "), dirs.join(", "));
    println!("swap endpoint  {}", if t.swap_endpoint.is_empty() { "-" } else { &t.swap_endpoint });
    if !t.contact.is_empty() {
        println!("contact        {}", t.contact.join(", "));
    }
    for f in &t.features {
        println!("feature        {} = {}", f.key, f.value);
    }
    println!("refresh        every {} s, each valid {} s", config.announce.refresh_secs, config.announce.ttl_secs);
    let client = DiscoveryClient::new(&config.discovery);
    let info = check_daemon(&client, &announcer).await.with_context(|| format!("checking {}", client.url()))?;
    println!("daemon         {} ({} mode, {} connected peers)", client.url(), info.mode, info.connected_peers);
    println!("OK: the daemon accepts this announcement");
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    if let Some(Command::GenerateKey { key_type }) = args.command {
        generate_key(key_type);
        return Ok(());
    }
    let config = Config::load(&args.config).with_context(|| format!("loading {}", args.config.display()))?;
    match args.command {
        Some(Command::Check) => check(&config).await,
        _ => {
            init_logging(&config);
            p2p_market_announcer::run(config, shutdown_signal()).await
        }
    }
}
