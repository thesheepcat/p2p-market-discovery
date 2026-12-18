//! `p2p-market-announcer`: keeps a market maker announced as online on the p2p-market-discovery
//! network, so the maker's own swap daemon never touches the peer-to-peer network.
//!
//! It holds the maker's signing key and a static description of the maker (swap directions, swap
//! endpoint, features, ...). Every `refresh_secs` it signs a fresh `MakerOnline` and publishes it
//! through the JSON-RPC API of a `p2p-market-discovery` daemon; when it stops, it publishes a
//! signed `MakerOffline`. The daemon validates and broadcasts both like any other announcement.

#![forbid(unsafe_code)]

pub mod config;

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use discovery_node::config::{MakersConfig, expand_home};
use discovery_node::maker::spam::NoSpamGuard;
use discovery_node::maker::store::MakerStore;
use discovery_node::maker::validate::{Validator, ValidatorConfig};
use discovery_node::{Clock, MakerId, MakerOffline, MakerOnline, MakerSigningKey, NetworkMode, SystemClock};
use http::{HeaderMap, HeaderValue};
use jsonrpsee::core::ClientError;
use jsonrpsee::core::client::ClientT;
use jsonrpsee::core::params::ObjectParams;
use jsonrpsee::http_client::HttpClientBuilder;
use serde_json::Value;
use tokio::time::Instant;

pub use config::Config;
use config::{DiscoveryConfig, MAX_TTL_SECS};

/// JSON-RPC error codes of `p2p-market-discovery` (see its `jsonrpc::codes`).
pub mod codes {
    pub const INVALID_PARAMS: i32 = -32602;
    pub const NOT_ENOUGH_PEERS: i32 = 1001;
    pub const SHUTTING_DOWN: i32 = 1002;
    pub const INTERNAL: i32 = 1003;
    pub const BOOTSTRAP_NODE: i32 = 1004;
}

/// A failed JSON-RPC call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// The daemon answered with an error.
    Rpc { code: i32, message: String },
    /// The daemon could not be reached, refused the cookie, or the cookie file is missing.
    Unreachable(String),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Rpc { code, message } => write!(f, "{message} (code {code})"),
            CallError::Unreachable(why) => f.write_str(why),
        }
    }
}

/// JSON-RPC client of one `p2p-market-discovery` daemon over HTTP. Reads the cookie file before
/// every call, so a restarted daemon (which writes a new cookie) is followed without a restart.
#[derive(Debug, Clone)]
pub struct DiscoveryClient {
    url: String,
    cookie_file: Option<PathBuf>,
    timeout: Duration,
}

impl DiscoveryClient {
    pub fn new(cfg: &DiscoveryConfig) -> Self {
        Self {
            url: cfg.url.clone(),
            cookie_file: cfg.cookie_file.as_deref().map(expand_home),
            timeout: Duration::from_secs(cfg.request_timeout_secs),
        }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    async fn call(&self, method: &str, params: ObjectParams) -> Result<Value, CallError> {
        let mut headers = HeaderMap::new();
        if let Some(path) = &self.cookie_file {
            let cookie = std::fs::read_to_string(path).map_err(|e| {
                CallError::Unreachable(format!(
                    "cannot read cookie file {}: {e} (is p2p-market-discovery running?)",
                    path.display()
                ))
            })?;
            let value = HeaderValue::from_str(cookie.trim())
                .map_err(|_| CallError::Unreachable(format!("cookie file {} holds no valid cookie", path.display())))?;
            headers.insert(http::header::AUTHORIZATION, value);
        }
        let client = HttpClientBuilder::default()
            .set_headers(headers)
            .request_timeout(self.timeout)
            .build(&self.url)
            .map_err(|e| CallError::Unreachable(format!("{}: {e}", self.url)))?;
        client.request::<Value, _>(method, params).await.map_err(|e| match e {
            ClientError::Call(err) => CallError::Rpc { code: err.code(), message: err.message().to_string() },
            other => CallError::Unreachable(format!("{}: {other}", self.url)),
        })
    }

    /// The daemon's `status`.
    pub async fn status(&self) -> Result<Value, CallError> {
        self.call("status", ObjectParams::new()).await
    }

    /// Publishes a signed envelope with `publishSigned`.
    pub async fn publish(&self, envelope: &[u8]) -> Result<(), CallError> {
        let mut p = ObjectParams::new();
        p.insert("envelope_hex", hex::encode(envelope)).expect("a string serializes");
        self.call("publishSigned", p).await.map(|_| ())
    }
}

/// Signs the maker's announcements. Sequences are Unix milliseconds, bumped when two messages
/// fall in the same millisecond, so they keep increasing across restarts without stored state.
pub struct Announcer {
    key: MakerSigningKey,
    template: MakerOnline,
    ttl_ms: u64,
    last_sequence: u64,
}

impl Announcer {
    pub fn new(key: MakerSigningKey, template: MakerOnline, ttl_secs: u64) -> Self {
        Self { key, template, ttl_ms: ttl_secs * 1000, last_sequence: 0 }
    }

    pub fn from_config(config: &Config) -> Result<Self, config::ConfigError> {
        Ok(Self::new(config.signing_key()?, config.template()?, config.announce.ttl_secs))
    }

    pub fn maker_id(&self) -> MakerId {
        self.key.maker_id()
    }

    fn next_sequence(&mut self, now_ms: u64) -> u64 {
        self.last_sequence = now_ms.max(self.last_sequence + 1);
        self.last_sequence
    }

    /// A signed `MakerOnline` created at `now_ms`.
    pub fn online(&mut self, now_ms: u64) -> Vec<u8> {
        let sequence = self.next_sequence(now_ms);
        self.key.sign_online(MakerOnline {
            created_at_ms: now_ms,
            expires_at_ms: now_ms + self.ttl_ms,
            sequence,
            ..self.template.clone()
        })
    }

    /// A signed `MakerOffline` created at `now_ms`.
    pub fn offline(&mut self, now_ms: u64) -> Vec<u8> {
        let sequence = self.next_sequence(now_ms);
        self.key.sign_offline(MakerOffline { version: 1, created_at_ms: now_ms, sequence, ..Default::default() })
    }

    /// Checks an announcement against the rules a node in `mode` applies, so a configuration the
    /// network would refuse (e.g. a clearnet swap endpoint on a tor network) stops the daemon at
    /// startup instead of failing on every refresh.
    pub fn preflight(&self, mode: NetworkMode, now_ms: u64) -> Result<(), String> {
        let validator = Validator::new(ValidatorConfig::from_makers(mode, &MakersConfig::default()), Arc::new(NoSpamGuard));
        let store = MakerStore::new(1, MAX_TTL_SECS * 1000);
        let envelope = self.key.sign_online(MakerOnline {
            created_at_ms: now_ms,
            expires_at_ms: now_ms + self.ttl_ms,
            sequence: 1,
            ..self.template.clone()
        });
        validator.validate(&envelope, &store, now_ms).map(|_| ()).map_err(|e| e.to_string())
    }
}

/// What the daemon's `status` says that matters here.
#[derive(Debug, Clone)]
pub struct DaemonInfo {
    pub mode: NetworkMode,
    pub peer_id: String,
    pub connected_peers: u64,
}

/// Reads the daemon's status and checks that it can publish this maker's announcements.
pub async fn check_daemon(client: &DiscoveryClient, announcer: &Announcer) -> anyhow::Result<DaemonInfo> {
    let status = client.status().await.map_err(|e| anyhow::anyhow!("{e}"))?;
    if status["bootstrap_node"].as_bool() == Some(true) {
        anyhow::bail!("{} is a dedicated bootstrap node, which cannot publish: use an ordinary node", client.url());
    }
    let mode: NetworkMode = serde_json::from_value(status["network_mode"].clone())
        .map_err(|_| anyhow::anyhow!("unexpected network_mode in the daemon's status: {}", status["network_mode"]))?;
    announcer
        .preflight(mode, SystemClock.now_ms())
        .map_err(|e| anyhow::anyhow!("the network ({mode} mode) would refuse this maker's announcement: {e}"))?;
    Ok(DaemonInfo {
        mode,
        peer_id: status["peer_id"].as_str().unwrap_or_default().to_string(),
        connected_peers: status["connected_peers"].as_u64().unwrap_or(0),
    })
}

/// Logs a failure once, and the recovery when it ends, instead of every retry.
#[derive(Default)]
struct Health {
    failing: Option<String>,
}

impl Health {
    fn failed(&mut self, what: &str, e: &CallError) {
        let msg = e.to_string();
        if self.failing.as_deref() != Some(msg.as_str()) {
            tracing::warn!(error = %msg, "{what} failed; retrying");
            self.failing = Some(msg);
        } else {
            tracing::debug!(error = %msg, "{what} failed again");
        }
    }

    fn ok(&mut self, what: &str) -> bool {
        let recovered = self.failing.take().is_some();
        if recovered {
            tracing::info!("{what} succeeded again");
        }
        recovered
    }
}

/// How a publish attempt ended.
enum Published {
    Yes,
    /// Not published by the deadline, or refused (already logged): the next refresh tries anew.
    No,
}

/// Publishes `envelope`, retrying while the daemon is unreachable or has no peers, until
/// `deadline`. A retry of the same envelope is accepted by the daemon as such.
async fn publish_until(
    client: &DiscoveryClient,
    envelope: &[u8],
    deadline: Instant,
    retry: Duration,
    health: &mut Health,
    what: &str,
) -> anyhow::Result<Published> {
    loop {
        match client.publish(envelope).await {
            Ok(()) => {
                health.ok(what);
                return Ok(Published::Yes);
            }
            Err(CallError::Rpc { code: codes::BOOTSTRAP_NODE, message }) => anyhow::bail!("{message}"),
            Err(CallError::Rpc { code: codes::INVALID_PARAMS, message }) => {
                // E.g. a clock far off from the network's: a new announcement may pass.
                tracing::error!(error = %message, "{what} refused by the daemon");
                return Ok(Published::No);
            }
            // No peers yet, daemon restarting or unreachable: try the same envelope again.
            Err(e) => health.failed(what, &e),
        }
        if Instant::now() + retry >= deadline {
            return Ok(Published::No);
        }
        tokio::time::sleep(retry).await;
    }
}

/// Runs until `shutdown` resolves: waits for the daemon, checks the announcement, announces the
/// maker every `refresh_secs`, then announces it offline.
pub async fn run(config: Config, shutdown: impl Future<Output = ()>) -> anyhow::Result<()> {
    let client = DiscoveryClient::new(&config.discovery);
    let mut announcer = Announcer::from_config(&config)?;
    let (refresh, retry) = (config.refresh(), config.retry());
    tokio::pin!(shutdown);
    let directions: Vec<String> = config.directions()?.iter().map(ToString::to_string).collect();
    tracing::info!(
        maker = %announcer.maker_id(),
        swap_types = %config.maker.swap_types.join(", "),
        directions = %directions.join(", "),
        swap_endpoint = %config.maker.swap_endpoint,
        discovery = client.url(),
        "starting"
    );

    // Wait for the daemon, then check that it can publish this announcement.
    let mut health = Health::default();
    let info = loop {
        let attempt = tokio::select! {
            r = client.status() => r,
            _ = &mut shutdown => return Ok(()),
        };
        match attempt {
            Ok(_) => break check_daemon(&client, &announcer).await?,
            Err(e) => health.failed("reaching p2p-market-discovery", &e),
        }
        tokio::select! {
            _ = tokio::time::sleep(retry) => {}
            _ = &mut shutdown => return Ok(()),
        }
    };
    health = Health::default();
    tracing::info!(mode = %info.mode, peer_id = %info.peer_id, connected_peers = info.connected_peers, "connected to p2p-market-discovery");

    let mut first = true;
    loop {
        let next_refresh = Instant::now() + refresh;
        let envelope = announcer.online(SystemClock.now_ms());
        let published = tokio::select! {
            r = publish_until(&client, &envelope, next_refresh, retry, &mut health, "announcing the maker online") => r?,
            _ = &mut shutdown => break,
        };
        if matches!(published, Published::Yes) {
            if first {
                tracing::info!(maker = %announcer.maker_id(), every_s = refresh.as_secs(), "maker announced online");
                first = false;
            } else {
                tracing::debug!("maker announcement refreshed");
            }
        }
        tokio::select! {
            _ = tokio::time::sleep_until(next_refresh) => {}
            _ = &mut shutdown => break,
        }
    }

    tracing::info!("stopping: announcing the maker offline");
    let envelope = announcer.offline(SystemClock.now_ms());
    let deadline = Instant::now() + Duration::from_secs(config.announce.offline_timeout_secs);
    match publish_until(
        &client,
        &envelope,
        deadline,
        retry.min(Duration::from_secs(1)),
        &mut health,
        "announcing the maker offline",
    )
    .await?
    {
        Published::Yes => tracing::info!("maker announced offline"),
        Published::No => {
            tracing::warn!("could not announce the maker offline: takers drop it when its last announcement expires")
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use discovery_node::maker::model::{Envelope, envelope};
    use discovery_node::{KeyType, SwapDirection};
    use prost::Message as _;

    fn decode_online(env: &[u8]) -> MakerOnline {
        match Envelope::decode(env).unwrap().kind {
            Some(envelope::Kind::Online(s)) => MakerOnline::decode(s.body.as_slice()).unwrap(),
            other => panic!("{other:?}"),
        }
    }

    fn announcer(endpoint: &str) -> Announcer {
        let template = MakerOnline {
            version: 1,
            directions: vec![SwapDirection::new("KAS", "BTC")],
            swap_endpoint: endpoint.into(),
            ..Default::default()
        };
        Announcer::new(MakerSigningKey::generate(KeyType::Secp256k1Schnorr), template, 180)
    }

    #[test]
    fn sequences_increase_even_within_a_millisecond() {
        let mut a = announcer("swap.example.com");
        let now = 1_800_000_000_000;
        let first = decode_online(&a.online(now));
        let second = decode_online(&a.online(now));
        assert_eq!((first.sequence, second.sequence), (now, now + 1));
        assert_eq!(first.expires_at_ms, now + 180_000);
        assert_eq!(first.maker_pubkey, a.maker_id().pubkey.to_vec());
        let off = a.offline(now);
        assert!(matches!(Envelope::decode(off.as_slice()).unwrap().kind, Some(envelope::Kind::Offline(_))));
        assert_eq!(a.last_sequence, now + 2);
        // A later clock reading wins over the bumped counter.
        assert_eq!(decode_online(&a.online(now + 10)).sequence, now + 10);
    }

    #[test]
    fn preflight_checks_the_mode() {
        let now = SystemClock.now_ms();
        assert!(announcer("swap.example.com").preflight(NetworkMode::Clearnet, now).is_ok());
        let err = announcer("swap.example.com").preflight(NetworkMode::Tor, now).unwrap_err();
        assert!(err.contains("swap_endpoint"), "{err}");
    }
}
