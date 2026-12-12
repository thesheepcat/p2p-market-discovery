//! Configuration: TOML file plus `P2P_OFFERS__<SECTION>__<KEY>` environment overrides, validated
//! at startup. Any inconsistency is a hard error: a misconfigured node never falls back to a
//! less private setup.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use figment::Figment;
use figment::providers::{Env, Format, Serialized, Toml};
use libp2p::Multiaddr;
use serde::{Deserialize, Serialize};

use crate::error::ConfigError;
use crate::mode::{NetworkMode, address_allowed, parse_onion_host_port, peer_id_of};
pub use crate::offer::book::FullBookPolicy;
use crate::offer::model::validate_market;

/// Prefix of environment variables that override file values, e.g.
/// `P2P_OFFERS__CONNECTIONS__MIN_PEERS=12`.
pub const ENV_PREFIX: &str = "P2P_OFFERS__";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub network_mode: NetworkMode,
    /// Run as a dedicated bootstrap node: join no market, hand joining nodes peer addresses over
    /// Kademlia and hang up after `bootstrap.session_secs`, so the node always has room for
    /// newcomers. See `[bootstrap]`.
    #[serde(default)]
    pub bootstrap_node: bool,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    #[serde(default)]
    pub tor: Option<TorConfig>,
    #[serde(default)]
    pub clearnet: Option<ClearnetConfig>,
    #[serde(default)]
    pub bootstrap: BootstrapConfig,
    #[serde(default)]
    pub connections: ConnectionsConfig,
    #[serde(default)]
    pub markets: MarketsConfig,
    #[serde(default)]
    pub offers: OffersConfig,
    #[serde(default)]
    pub snapshot: SnapshotConfig,
    #[serde(default)]
    pub anti_spam: AntiSpamConfig,
    #[serde(default)]
    pub api: ApiConfig,
    #[serde(default)]
    pub jsonrpc: JsonRpcConfig,
    #[serde(default)]
    pub metrics: MetricsConfig,
    #[serde(default)]
    pub log: LogConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TorConfig {
    #[serde(default = "default_socks_proxy")]
    pub socks_proxy: String,
    /// `<56 chars>.onion:<port>`, from `HiddenServiceDir/hostname`.
    pub onion_address: String,
    /// Target of `HiddenServicePort`; MUST be loopback.
    #[serde(default = "default_onion_listen")]
    pub onion_listen: String,
    #[serde(default = "yes")]
    pub stream_isolation: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClearnetConfig {
    /// `host:port` socket addresses or multiaddrs.
    #[serde(default = "default_clearnet_listen")]
    pub listen: Vec<String>,
    /// Optional public multiaddr advertised to peers, e.g. `/ip4/203.0.113.7/tcp/4002`.
    #[serde(default)]
    pub public_address: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BootstrapConfig {
    /// Full multiaddrs with `/p2p/<peer id>`. Empty means the built-in list for the mode.
    #[serde(default)]
    pub peers: Vec<String>,
    /// Bootstrap node only: how long a connection may last before the node hangs up.
    /// Default 10 s in clearnet mode, 30 s in tor mode.
    #[serde(default)]
    pub session_secs: Option<u64>,
    /// Bootstrap node only: concurrent incoming sessions; above it the oldest is dropped.
    #[serde(default = "d_max_sessions")]
    pub max_sessions: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionsConfig {
    #[serde(default = "d_min_peers")]
    pub min_peers: usize,
    #[serde(default = "d_min_outbound")]
    pub min_outbound: usize,
    #[serde(default = "d_max_established")]
    pub max_established: u32,
    #[serde(default = "d_max_established_incoming")]
    pub max_established_incoming: u32,
    #[serde(default = "d_max_pending")]
    pub max_pending_incoming: u32,
    #[serde(default = "d_max_pending")]
    pub max_pending_outgoing: u32,
    #[serde(default = "d_idle_timeout")]
    pub idle_timeout_secs: u64,
    /// Every this many seconds (±25 %), replace one outbound peer with a random peer from the
    /// Kademlia table, so an attacker who holds outbound slots cannot keep them forever.
    /// 0 turns rotation off; otherwise at least 60.
    #[serde(default = "d_rotation_interval")]
    pub rotation_interval_secs: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketsConfig {
    /// Markets (GossipSub topics) joined at startup.
    #[serde(default)]
    pub subscribe: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OffersConfig {
    /// Live books per maker key, across all markets.
    #[serde(default = "d_max_books_per_maker")]
    pub max_books_per_maker: usize,
    #[serde(default = "d_max_book_entries")]
    pub max_book_entries: usize,
    /// What a full book does with a book from a maker it does not hold yet.
    #[serde(default)]
    pub full_book_policy: FullBookPolicy,
    #[serde(default = "d_max_future_skew")]
    pub max_future_skew_secs: u64,
    #[serde(default = "d_max_ttl")]
    pub max_ttl_secs: u64,
    /// Messages per (maker, market) allowed in a burst.
    #[serde(default = "d_rate_burst")]
    pub rate_limit_burst: u32,
    /// One token is refilled every this many seconds.
    #[serde(default = "d_rate_period")]
    pub rate_limit_period_secs: u64,
    #[serde(default = "d_max_sides")]
    pub max_sides: usize,
    #[serde(default = "d_max_levels")]
    pub max_levels_per_side: usize,
}

/// Optional snapshot protocol (milestone M6). Not built in this version.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub peers: usize,
}

/// Optional anti-spam proof-of-work (milestone M7). Only `none` is built in this version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AntiSpamConfig {
    #[serde(default = "d_anti_spam_kind")]
    pub kind: String,
    #[serde(default)]
    pub pow_effort: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiConfig {
    /// Unix socket of the daemon API, relative to `data_dir` unless absolute.
    #[serde(default = "d_api_socket")]
    pub socket: PathBuf,
    /// Require the cookie on both APIs (gRPC and JSON-RPC). `false` is for local development and
    /// testing only: any local process (and, for JSON-RPC, any allowed browser origin) can then
    /// use the daemon, publishing included.
    #[serde(default = "d_true")]
    pub require_cookie: bool,
}

/// Daemon only: JSON-RPC 2.0 API (WebSocket and HTTP), a second way in next to the gRPC Unix
/// socket.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonRpcConfig {
    #[serde(default)]
    pub enabled: bool,
    /// MUST be loopback.
    #[serde(default = "d_jsonrpc_listen")]
    pub listen: String,
    /// Browser origins allowed to connect, e.g. `http://localhost:5173`. Requests carrying any
    /// other `Origin` header are refused; clients outside a browser send none.
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    #[serde(default)]
    pub enabled: bool,
    /// MUST be loopback.
    #[serde(default = "d_metrics_listen")]
    pub listen: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    #[serde(default = "d_log_level")]
    pub level: String,
    #[serde(default = "d_log_format")]
    pub format: LogFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    Text,
    Json,
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("~/.p2p-offers")
}
fn default_socks_proxy() -> String {
    "127.0.0.1:9050".into()
}
fn default_onion_listen() -> String {
    "127.0.0.1:4001".into()
}
fn default_clearnet_listen() -> Vec<String> {
    vec!["0.0.0.0:4002".into(), "[::]:4002".into()]
}
fn yes() -> bool {
    true
}
fn d_min_peers() -> usize {
    8
}
fn d_min_outbound() -> usize {
    4
}
fn d_max_established() -> u32 {
    50
}
fn d_max_established_incoming() -> u32 {
    30
}
fn d_max_pending() -> u32 {
    10
}
fn d_idle_timeout() -> u64 {
    60
}
fn d_max_sessions() -> u32 {
    256
}
fn d_rotation_interval() -> u64 {
    2700
}
fn d_max_books_per_maker() -> usize {
    8
}
fn d_max_book_entries() -> usize {
    50_000
}
fn d_max_future_skew() -> u64 {
    30
}
fn d_max_ttl() -> u64 {
    180
}
fn d_rate_burst() -> u32 {
    3
}
fn d_rate_period() -> u64 {
    10
}
fn d_max_sides() -> usize {
    8
}
fn d_max_levels() -> usize {
    32
}
fn d_anti_spam_kind() -> String {
    "none".into()
}
fn d_true() -> bool {
    true
}
fn d_api_socket() -> PathBuf {
    PathBuf::from("node.sock")
}
fn d_jsonrpc_listen() -> String {
    "127.0.0.1:9470".into()
}
fn d_metrics_listen() -> String {
    "127.0.0.1:9464".into()
}
fn d_log_level() -> String {
    "info".into()
}
fn d_log_format() -> LogFormat {
    LogFormat::Text
}

macro_rules! default_from_serde {
    ($($t:ty),*) => {$(
        impl Default for $t {
            fn default() -> Self {
                serde_json::from_str("{}").expect("all fields have serde defaults")
            }
        }
    )*};
}
default_from_serde!(
    BootstrapConfig,
    ConnectionsConfig,
    OffersConfig,
    AntiSpamConfig,
    ApiConfig,
    JsonRpcConfig,
    MetricsConfig,
    LogConfig
);

/// Settings derived from a validated [`Config`], in the types the node uses.
#[derive(Debug, Clone)]
pub struct Resolved {
    pub mode: NetworkMode,
    pub data_dir: PathBuf,
    pub listen: Vec<Multiaddr>,
    /// Addresses advertised to peers (Identify, Kademlia, offer `contact`).
    pub external: Vec<Multiaddr>,
    pub socks_proxy: Option<SocketAddr>,
    pub stream_isolation: bool,
    pub bootstrap: Vec<Multiaddr>,
    pub metrics_listen: Option<SocketAddr>,
    /// Daemon JSON-RPC API address, when enabled.
    pub jsonrpc_listen: Option<SocketAddr>,
    /// Dedicated bootstrap node (see [`Config::bootstrap_node`]).
    pub bootstrap_node: bool,
    /// Bootstrap node: lifetime of a connection.
    pub session: Duration,
}

impl Config {
    /// Loads a TOML file, applies environment overrides and validates the result.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        Self::from_figment(Figment::new().merge(Toml::file_exact(path)))
    }

    /// Parses TOML text, applies environment overrides and validates the result.
    pub fn from_toml_str(toml: &str) -> Result<Self, ConfigError> {
        Self::from_figment(Figment::new().merge(Toml::string(toml)))
    }

    fn from_figment(figment: Figment) -> Result<Self, ConfigError> {
        let config: Config =
            figment.merge(Env::prefixed(ENV_PREFIX).split("__")).extract().map_err(|e| ConfigError::Parse(e.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    /// A clearnet configuration for tests and tools: listens on `listen`, advertises it as the
    /// public address, keeps its data in `data_dir`.
    pub fn clearnet_for_tests(data_dir: &Path, listen: SocketAddr) -> Self {
        let public = socket_to_multiaddr(listen);
        let mut config: Config = Figment::from(Serialized::defaults(serde_json::json!({
            "network_mode": "clearnet",
            "data_dir": data_dir,
            "clearnet": { "listen": [listen.to_string()], "public_address": public.to_string() },
        })))
        .extract()
        .expect("test config is well formed");
        config.connections.min_peers = 4;
        config.connections.min_outbound = 2;
        config
    }

    /// Runs every startup check that does not need the network.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.resolve().map(|_| ())
    }

    /// Validates the configuration and converts it into the types the node uses.
    pub fn resolve(&self) -> Result<Resolved, ConfigError> {
        let mode = self.network_mode;
        let invalid = |field: &str, why: String| ConfigError::Invalid { field: field.to_string(), reason: why };

        let (listen, external, socks_proxy, stream_isolation) = match mode {
            NetworkMode::Tor => {
                let tor = self.tor.as_ref().ok_or(ConfigError::MissingSection("tor"))?;
                let socks: SocketAddr = tor
                    .socks_proxy
                    .parse()
                    .map_err(|_| invalid("tor.socks_proxy", format!("`{}` is not ip:port", tor.socks_proxy)))?;
                let onion = parse_onion_host_port(&tor.onion_address).ok_or_else(|| {
                    invalid("tor.onion_address", format!("`{}` is not a valid v3 <56 chars>.onion:<port>", tor.onion_address))
                })?;
                let listen: SocketAddr = tor
                    .onion_listen
                    .parse()
                    .map_err(|_| invalid("tor.onion_listen", format!("`{}` is not ip:port", tor.onion_listen)))?;
                if !listen.ip().is_loopback() {
                    return Err(invalid("tor.onion_listen", "MUST be a loopback address in tor mode".into()));
                }
                (vec![socket_to_multiaddr(listen)], vec![onion], Some(socks), tor.stream_isolation)
            }
            NetworkMode::Clearnet => {
                let clear = self.clearnet.as_ref().ok_or(ConfigError::MissingSection("clearnet"))?;
                if clear.listen.is_empty() {
                    return Err(invalid("clearnet.listen", "at least one listen address is required".into()));
                }
                let listen = clear
                    .listen
                    .iter()
                    .map(|s| {
                        parse_listen(s)
                            .ok_or_else(|| invalid("clearnet.listen", format!("`{s}` is not ip:port or /ip4|ip6/../tcp/..")))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let mut external = Vec::new();
                if !clear.public_address.is_empty() {
                    let addr: Multiaddr = clear.public_address.parse().map_err(|_| {
                        invalid("clearnet.public_address", format!("`{}` is not a multiaddr", clear.public_address))
                    })?;
                    if !address_allowed(mode, &addr) || peer_id_of(&addr).is_some() {
                        return Err(invalid("clearnet.public_address", "must be /ip4|ip6|dns/../tcp/<port> without /p2p".into()));
                    }
                    external.push(addr);
                }
                (listen, external, None, false)
            }
        };

        let bootstrap_src: Vec<String> = if self.bootstrap.peers.is_empty() {
            crate::discovery::builtin_bootstrap(mode).iter().map(|s| s.to_string()).collect()
        } else {
            self.bootstrap.peers.clone()
        };
        let bootstrap = bootstrap_src
            .iter()
            .map(|s| {
                let addr: Multiaddr = s.parse().map_err(|_| invalid("bootstrap.peers", format!("`{s}` is not a multiaddr")))?;
                if peer_id_of(&addr).is_none() {
                    return Err(invalid("bootstrap.peers", format!("`{s}` must end with /p2p/<peer id>")));
                }
                if !address_allowed(mode, &addr) {
                    return Err(invalid("bootstrap.peers", format!("`{s}` is not allowed in {mode} mode")));
                }
                Ok(addr)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let c = &self.connections;
        if c.min_outbound > c.min_peers {
            return Err(invalid("connections.min_outbound", "must not exceed min_peers".into()));
        }
        if c.min_peers == 0 || c.min_peers > c.max_established as usize {
            return Err(invalid("connections.min_peers", "must be between 1 and max_established".into()));
        }
        if c.max_established_incoming >= c.max_established {
            return Err(invalid("connections.max_established_incoming", "must be lower than max_established".into()));
        }
        let b = &self.bootstrap;
        if self.bootstrap_node && !self.markets.subscribe.is_empty() {
            return Err(invalid("markets.subscribe", "a bootstrap node joins no market: leave it empty".into()));
        }
        if b.session_secs.is_some_and(|s| !(2..=300).contains(&s)) {
            return Err(invalid("bootstrap.session_secs", "must be between 2 and 300".into()));
        }
        if !(1..=10_000).contains(&b.max_sessions) {
            return Err(invalid("bootstrap.max_sessions", "must be between 1 and 10000".into()));
        }
        let session = Duration::from_secs(b.session_secs.unwrap_or(match mode {
            NetworkMode::Tor => 30,
            NetworkMode::Clearnet => 10,
        }));
        if c.rotation_interval_secs != 0 && c.rotation_interval_secs < 60 {
            return Err(invalid("connections.rotation_interval_secs", "must be 0 (off) or at least 60".into()));
        }

        for m in &self.markets.subscribe {
            validate_market(m).map_err(|e| invalid("markets.subscribe", e.to_string()))?;
        }

        let o = &self.offers;
        if o.max_ttl_secs == 0 || o.max_ttl_secs > 3600 {
            return Err(invalid("offers.max_ttl_secs", "must be between 1 and 3600".into()));
        }
        if o.rate_limit_burst == 0 || o.rate_limit_period_secs == 0 {
            return Err(invalid("offers.rate_limit_*", "burst and period must be positive".into()));
        }
        if o.max_books_per_maker == 0 || o.max_book_entries == 0 || o.max_sides == 0 || o.max_levels_per_side == 0 {
            return Err(invalid("offers", "limits must be positive".into()));
        }

        if self.snapshot.enabled {
            return Err(ConfigError::NotBuilt("snapshot protocol (snapshot.enabled = true)"));
        }
        if self.anti_spam.kind != "none" {
            return Err(ConfigError::NotBuilt("anti-spam proof-of-work (anti_spam.kind != \"none\")"));
        }

        let metrics_listen = if self.metrics.enabled {
            let addr: SocketAddr = self
                .metrics
                .listen
                .parse()
                .map_err(|_| invalid("metrics.listen", format!("`{}` is not ip:port", self.metrics.listen)))?;
            if !addr.ip().is_loopback() {
                return Err(invalid("metrics.listen", "MUST be a loopback address".into()));
            }
            Some(addr)
        } else {
            None
        };

        let jsonrpc_listen = if self.jsonrpc.enabled {
            let addr: SocketAddr = self
                .jsonrpc
                .listen
                .parse()
                .map_err(|_| invalid("jsonrpc.listen", format!("`{}` is not ip:port", self.jsonrpc.listen)))?;
            if !addr.ip().is_loopback() {
                return Err(invalid("jsonrpc.listen", "MUST be a loopback address".into()));
            }
            if let Some(o) = self.jsonrpc.allowed_origins.iter().find(|o| o.is_empty() || o.as_str() == "*" || o.ends_with('/')) {
                return Err(invalid(
                    "jsonrpc.allowed_origins",
                    format!("`{o}`: list exact origins such as http://localhost:5173"),
                ));
            }
            Some(addr)
        } else {
            None
        };

        Ok(Resolved {
            mode,
            data_dir: expand_home(&self.data_dir),
            listen,
            external,
            socks_proxy,
            stream_isolation,
            bootstrap,
            metrics_listen,
            jsonrpc_listen,
            bootstrap_node: self.bootstrap_node,
            session,
        })
    }

    pub fn idle_timeout(&self) -> Duration {
        Duration::from_secs(self.connections.idle_timeout_secs)
    }

    /// Outbound peer rotation period, `None` when off.
    pub fn rotation_interval(&self) -> Option<Duration> {
        (self.connections.rotation_interval_secs > 0).then(|| Duration::from_secs(self.connections.rotation_interval_secs))
    }

    /// Absolute path of the daemon API socket.
    pub fn api_socket_path(&self) -> PathBuf {
        let data_dir = expand_home(&self.data_dir);
        if self.api.socket.is_absolute() { self.api.socket.clone() } else { data_dir.join(&self.api.socket) }
    }
}

fn parse_listen(s: &str) -> Option<Multiaddr> {
    if s.starts_with('/') {
        let addr: Multiaddr = s.parse().ok()?;
        let mut it = addr.iter();
        match (it.next(), it.next(), it.next()) {
            (
                Some(libp2p::multiaddr::Protocol::Ip4(_) | libp2p::multiaddr::Protocol::Ip6(_)),
                Some(libp2p::multiaddr::Protocol::Tcp(_)),
                None,
            ) => Some(addr),
            _ => None,
        }
    } else {
        s.parse::<SocketAddr>().ok().map(socket_to_multiaddr)
    }
}

/// `1.2.3.4:5` -> `/ip4/1.2.3.4/tcp/5`.
pub fn socket_to_multiaddr(addr: SocketAddr) -> Multiaddr {
    use libp2p::multiaddr::Protocol;
    let ip = match addr.ip() {
        std::net::IpAddr::V4(v4) => Protocol::Ip4(v4),
        std::net::IpAddr::V6(v6) => Protocol::Ip6(v6),
    };
    Multiaddr::empty().with(ip).with(Protocol::Tcp(addr.port()))
}

/// Expands a leading `~` to `$HOME`.
pub fn expand_home(p: &Path) -> PathBuf {
    match p.strip_prefix("~") {
        Ok(rest) => std::env::var_os("HOME").map(PathBuf::from).unwrap_or_default().join(rest),
        Err(_) => p.to_path_buf(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mode::onion3_label_for_pubkey;

    fn onion() -> String {
        format!("{}.onion:4001", onion3_label_for_pubkey(&[9u8; 32]))
    }

    fn tor_toml(extra: &str) -> String {
        format!("network_mode = \"tor\"\n[tor]\nonion_address = \"{}\"\n{extra}", onion())
    }

    #[test]
    fn example_config_loads() {
        let c = Config::from_toml_str(include_str!("../../../node.example.toml")).unwrap();
        assert!(!c.bootstrap_node);
        let seed = include_str!("../../../node.example.toml")
            .replace("bootstrap_node = false", "bootstrap_node = true")
            .replace("subscribe = [\"KAS-BTC\"]", "subscribe = []");
        let c = Config::from_toml_str(&seed).unwrap_or_else(|e| panic!("{e}"));
        let r = c.resolve().unwrap();
        assert!(r.bootstrap_node);
        assert_eq!(r.session, Duration::from_secs(10));
    }

    #[test]
    fn defaults_match_spec() {
        let c = Config::from_toml_str("network_mode = \"clearnet\"\n[clearnet]\n").unwrap();
        assert_eq!(c.connections.min_peers, 8);
        assert_eq!(c.connections.min_outbound, 4);
        assert_eq!(c.connections.max_established, 50);
        assert_eq!(c.connections.max_established_incoming, 30);
        assert_eq!(c.offers.max_book_entries, 50_000);
        assert_eq!(c.offers.full_book_policy, FullBookPolicy::NewestFirst);
        assert_eq!(c.offers.max_ttl_secs, 180);
        assert_eq!(c.clearnet.unwrap().listen.len(), 2);
    }

    #[test]
    fn tor_config_ok() {
        let c = Config::from_toml_str(&tor_toml("")).unwrap();
        let r = c.resolve().unwrap();
        assert_eq!(r.listen[0].to_string(), "/ip4/127.0.0.1/tcp/4001");
        assert!(r.external[0].to_string().starts_with("/onion3/"));
        assert_eq!(r.socks_proxy.unwrap().to_string(), "127.0.0.1:9050");
    }

    #[test]
    fn refuses_invalid_configurations() {
        let cases = [
            "network_mode = \"tor\"\n".to_string(),      // missing [tor]
            "network_mode = \"clearnet\"\n".to_string(), // missing [clearnet]
            "network_mode = \"tor\"\n[tor]\nonion_address = \"abc.onion:1\"\n".to_string(), // bad onion
            tor_toml("onion_listen = \"0.0.0.0:4001\"\n"), // non-loopback listen
            tor_toml("socks_proxy = \"nope\"\n"),
            tor_toml("[bootstrap]\npeers = [\"/ip4/1.2.3.4/tcp/1/p2p/12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo\"]\n"),
            tor_toml("[metrics]\nenabled = true\nlisten = \"0.0.0.0:9464\"\n"),
            tor_toml("[jsonrpc]\nenabled = true\nlisten = \"0.0.0.0:9470\"\n"),
            tor_toml("[jsonrpc]\nenabled = true\nlisten = \"localhost\"\n"),
            tor_toml("[jsonrpc]\nenabled = true\nallowed_origins = [\"*\"]\n"),
            tor_toml("[snapshot]\nenabled = true\n"),
            tor_toml("[anti_spam]\nkind = \"pow\"\n"),
            tor_toml("[markets]\nsubscribe = [\"apple-usd\"]\n"),
            tor_toml("[connections]\nmin_outbound = 9\n"),
            tor_toml("[connections]\nrotation_interval_secs = 30\n"),
            format!("bootstrap_node = true\n{}", tor_toml("[markets]\nsubscribe = [\"KAS-BTC\"]\n")),
            tor_toml("[bootstrap]\nsession_secs = 1\n"),
            tor_toml("[bootstrap]\nmax_sessions = 0\n"),
            tor_toml("[unknown]\nx = 1\n"),
            "network_mode = \"clearnet\"\n[clearnet]\npublic_address = \"/onion3/x\"\n".to_string(),
            "network_mode = \"clearnet\"\n[clearnet]\n[bootstrap]\npeers = [\"/ip4/1.2.3.4/tcp/1\"]\n".to_string(),
            "network_mode = \"hybrid\"\n".to_string(),
        ];
        for (i, toml) in cases.iter().enumerate() {
            assert!(Config::from_toml_str(toml).is_err(), "case {i} should fail:\n{toml}");
        }
    }

    #[test]
    fn test_config_resolves() {
        let dir = tempfile::tempdir().unwrap();
        let c = Config::clearnet_for_tests(dir.path(), "127.0.0.1:4555".parse().unwrap());
        let r = c.resolve().unwrap();
        assert_eq!(r.external[0].to_string(), "/ip4/127.0.0.1/tcp/4555");
    }
}
