//! Configuration: TOML file plus `P2P_MARKET_ANNOUNCER__<SECTION>__<KEY>` environment overrides,
//! validated at startup.
//!
//! The file holds the maker's secret key, so it must not be readable by other users (on Unix the
//! daemon refuses to start otherwise). The key can instead come from the environment
//! (`P2P_MARKET_ANNOUNCER__MAKER__SECRET_KEY_HEX`), e.g. from a container secret.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use discovery_node::maker::model::{MAX_CONTACTS, MAX_DIRECTIONS, MAX_FEATURES};
use discovery_node::{Feature, KeyType, MakerOnline, MakerSigningKey, SwapDirection, validate_asset};
use figment::Figment;
use figment::providers::{Env, Format, Toml};
use serde::{Deserialize, Serialize};

/// Prefix of environment variables that override file values, e.g.
/// `P2P_MARKET_ANNOUNCER__MAKER__SECRET_KEY_HEX=...`.
pub const ENV_PREFIX: &str = "P2P_MARKET_ANNOUNCER__";

/// satkas swap types and the network swap direction each one is announced as, `(from_asset,
/// to_asset)` from the taker's side: `kas2btc` means "a taker swaps KAS into BTC with this maker".
/// The same table as satkas (`satkas/core/p2p/discovery_client.py`, `SWAP_TYPE_DIRECTION`), so a
/// maker announces the same directions through the announcer as through satkas itself. LN is the
/// asset code for Lightning.
pub const SWAP_TYPES: &[(&str, (&str, &str))] =
    &[("kas2btc", ("KAS", "BTC")), ("btc2kas", ("BTC", "KAS")), ("kas2sat", ("KAS", "LN")), ("sat2kas", ("LN", "KAS"))];

/// Longest announcement lifetime the network accepts (the discovery nodes' default
/// `makers.max_ttl_secs`).
pub const MAX_TTL_SECS: u64 = 180;
/// Shortest refresh interval: each maker may send one message every 10 s after a burst of 3
/// (the nodes' default `makers.rate_limit_period_secs`).
pub const MIN_REFRESH_SECS: u64 = 10;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub discovery: DiscoveryConfig,
    pub maker: MakerConfig,
    #[serde(default)]
    pub announce: AnnounceConfig,
    #[serde(default)]
    pub log: LogConfig,
}

/// The `p2p-market-discovery` daemon that publishes the announcements.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryConfig {
    /// Its JSON-RPC endpoint (`[jsonrpc] enabled = true` there), e.g. `http://127.0.0.1:9470`.
    #[serde(default = "d_url")]
    pub url: String,
    /// Its cookie file, `<data_dir>/.cookie`. Read again before every request, since the daemon
    /// writes a new cookie each time it starts. Leave it out when the daemon runs with
    /// `api.require_cookie = false`.
    #[serde(default)]
    pub cookie_file: Option<PathBuf>,
    /// Timeout of one JSON-RPC request.
    #[serde(default = "d_request_timeout")]
    pub request_timeout_secs: u64,
}

/// The maker and what it announces.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MakerConfig {
    /// `secp256k1` (BIP340 Schnorr, e.g. the satkas node key) or `ed25519`.
    pub key_type: KeyTypeName,
    /// The maker's 32-byte secret key, hex.
    pub secret_key_hex: String,
    /// satkas swap types served, e.g. `kas2btc`: see [`SWAP_TYPES`].
    pub swap_types: Vec<String>,
    /// Where takers reach the maker. In tor mode a v3 onion host, in clearnet mode anything else.
    #[serde(default)]
    pub swap_endpoint: String,
    /// Optional multiaddrs of the maker's own p2p node, ending with `/p2p/<peer id>`.
    #[serde(default)]
    pub contact: Vec<String>,
    /// Free-form capability flags, e.g. `proto = "2"`.
    #[serde(default)]
    pub features: BTreeMap<String, String>,
}

impl fmt::Debug for MakerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MakerConfig")
            .field("key_type", &self.key_type)
            .field("secret_key_hex", &"<redacted>")
            .field("swap_types", &self.swap_types)
            .field("swap_endpoint", &self.swap_endpoint)
            .field("contact", &self.contact)
            .field("features", &self.features)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KeyTypeName {
    Secp256k1,
    Ed25519,
}

impl KeyTypeName {
    pub fn key_type(self) -> KeyType {
        match self {
            KeyTypeName::Secp256k1 => KeyType::Secp256k1Schnorr,
            KeyTypeName::Ed25519 => KeyType::Ed25519,
        }
    }
}

/// When to announce.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnnounceConfig {
    /// A new announcement every this many seconds.
    #[serde(default = "d_refresh")]
    pub refresh_secs: u64,
    /// Lifetime of each announcement: takers drop the maker this long after the last one that
    /// reached them. At most 180, and more than `refresh_secs`.
    #[serde(default = "d_ttl")]
    pub ttl_secs: u64,
    /// Delay before retrying a publish that failed (daemon unreachable, no peers yet).
    #[serde(default = "d_retry")]
    pub retry_secs: u64,
    /// How long to keep trying to send `MakerOffline` on shutdown.
    #[serde(default = "d_offline_timeout")]
    pub offline_timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    #[serde(default = "d_log_level")]
    pub level: String,
    #[serde(default)]
    pub format: LogFormat,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

fn d_url() -> String {
    "http://127.0.0.1:9470".into()
}
fn d_request_timeout() -> u64 {
    10
}
fn d_refresh() -> u64 {
    60
}
fn d_ttl() -> u64 {
    MAX_TTL_SECS
}
fn d_retry() -> u64 {
    5
}
fn d_offline_timeout() -> u64 {
    10
}
fn d_log_level() -> String {
    "info".into()
}

impl Default for AnnounceConfig {
    fn default() -> Self {
        Self { refresh_secs: d_refresh(), ttl_secs: d_ttl(), retry_secs: d_retry(), offline_timeout_secs: d_offline_timeout() }
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self { level: d_log_level(), format: LogFormat::default() }
    }
}

/// A configuration problem; the daemon does not start.
#[derive(Debug)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn invalid(field: &str, why: impl fmt::Display) -> ConfigError {
    ConfigError(format!("invalid `{field}`: {why}"))
}

impl Config {
    /// Loads a TOML file, applies environment overrides and validates the result. Refuses a file
    /// that holds the secret key and is readable by other users.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let file = Figment::from(Toml::file_exact(path));
        if file.find_value("maker.secret_key_hex").is_ok() {
            check_private(path)?;
        }
        Self::from_figment(file)
    }

    /// Parses TOML text, applies environment overrides and validates the result.
    pub fn from_toml_str(toml: &str) -> Result<Self, ConfigError> {
        Self::from_figment(Figment::from(Toml::string(toml)))
    }

    fn from_figment(figment: Figment) -> Result<Self, ConfigError> {
        let config: Config = figment
            .merge(Env::prefixed(ENV_PREFIX).split("__"))
            .extract()
            .map_err(|e| ConfigError(format!("cannot read configuration: {e}")))?;
        config.validate()?;
        Ok(config)
    }

    /// Every check that needs no network. Rules that depend on the discovery daemon's network
    /// mode (the swap endpoint and contacts) are checked once its mode is known.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let url: http::Uri = self.discovery.url.parse().map_err(|e| invalid("discovery.url", e))?;
        if !matches!(url.scheme_str(), Some("http") | Some("https")) {
            return Err(invalid("discovery.url", "must be http://host:port (the daemon's JSON-RPC endpoint)"));
        }
        if self.discovery.request_timeout_secs == 0 {
            return Err(invalid("discovery.request_timeout_secs", "must be at least 1"));
        }
        self.signing_key()?;
        self.directions()?;
        let m = &self.maker;
        if m.swap_endpoint.is_empty() && m.contact.is_empty() {
            return Err(invalid("maker.swap_endpoint", "a swap_endpoint or at least one contact address is required"));
        }
        if m.contact.len() > MAX_CONTACTS {
            return Err(invalid("maker.contact", format!("at most {MAX_CONTACTS} addresses")));
        }
        if m.features.len() > MAX_FEATURES {
            return Err(invalid("maker.features", format!("at most {MAX_FEATURES} entries")));
        }
        let a = &self.announce;
        if a.ttl_secs > MAX_TTL_SECS {
            return Err(invalid("announce.ttl_secs", format!("the network accepts at most {MAX_TTL_SECS}")));
        }
        if a.refresh_secs < MIN_REFRESH_SECS {
            return Err(invalid(
                "announce.refresh_secs",
                format!("at least {MIN_REFRESH_SECS} (the network's per-maker rate limit)"),
            ));
        }
        if a.refresh_secs >= a.ttl_secs {
            return Err(invalid(
                "announce.refresh_secs",
                "must be less than announce.ttl_secs, or the maker drops out between refreshes",
            ));
        }
        if a.retry_secs == 0 {
            return Err(invalid("announce.retry_secs", "must be at least 1"));
        }
        Ok(())
    }

    /// The maker's signing key.
    pub fn signing_key(&self) -> Result<MakerSigningKey, ConfigError> {
        let field = "maker.secret_key_hex";
        let bytes = hex::decode(self.maker.secret_key_hex.trim()).map_err(|_| invalid(field, "not hex"))?;
        let secret: [u8; 32] = bytes.try_into().map_err(|_| invalid(field, "must be 32 bytes (64 hex characters)"))?;
        match self.maker.key_type {
            KeyTypeName::Ed25519 => Ok(MakerSigningKey::ed25519_from_bytes(&secret)),
            KeyTypeName::Secp256k1 => {
                MakerSigningKey::secp256k1_from_bytes(&secret).map_err(|_| invalid(field, "not a valid secp256k1 secret key"))
            }
        }
    }

    /// The network swap directions of the configured swap types, in the configured order.
    pub fn directions(&self) -> Result<Vec<SwapDirection>, ConfigError> {
        let field = "maker.swap_types";
        let list = &self.maker.swap_types;
        if list.is_empty() || list.len() > MAX_DIRECTIONS {
            return Err(invalid(field, format!("1 to {MAX_DIRECTIONS} swap types required")));
        }
        let mut out: Vec<SwapDirection> = Vec::with_capacity(list.len());
        for name in list {
            let Some((_, (from, to))) = SWAP_TYPES.iter().find(|(t, _)| t == name) else {
                let known: Vec<&str> = SWAP_TYPES.iter().map(|(t, _)| *t).collect();
                return Err(invalid(field, format!("unknown swap type `{name}`; known: {}", known.join(", "))));
            };
            debug_assert!(validate_asset(from) && validate_asset(to) && from != to);
            let d = SwapDirection::new(from, to);
            if out.contains(&d) {
                return Err(invalid(field, format!("`{name}` is listed twice")));
            }
            out.push(d);
        }
        Ok(out)
    }

    /// The announcement every refresh sends, without key, times and sequence (filled in when it
    /// is signed).
    pub fn template(&self) -> Result<MakerOnline, ConfigError> {
        Ok(MakerOnline {
            version: 1,
            directions: self.directions()?,
            swap_endpoint: self.maker.swap_endpoint.clone(),
            contact: self.maker.contact.clone(),
            features: self.maker.features.iter().map(|(k, v)| Feature { key: k.clone(), value: v.clone() }).collect(),
            ..Default::default()
        })
    }

    pub fn refresh(&self) -> Duration {
        Duration::from_secs(self.announce.refresh_secs)
    }

    pub fn retry(&self) -> Duration {
        Duration::from_secs(self.announce.retry_secs)
    }
}

#[cfg(unix)]
fn check_private(path: &Path) -> Result<(), ConfigError> {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(path).map_err(|e| ConfigError(format!("{}: {e}", path.display())))?.permissions().mode();
    if mode & 0o077 != 0 {
        return Err(ConfigError(format!(
            "{} holds the maker's secret key but other users can access it (mode {:o}): run `chmod 600 {}`",
            path.display(),
            mode & 0o777,
            path.display()
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_private(_path: &Path) -> Result<(), ConfigError> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "4242424242424242424242424242424242424242424242424242424242424242";

    fn toml(maker_extra: &str, announce: &str) -> String {
        format!(
            r#"
[discovery]
url = "http://127.0.0.1:9470"

[maker]
key_type = "secp256k1"
secret_key_hex = "{KEY}"
swap_types = ["kas2btc", "btc2kas"]
swap_endpoint = "swap.example.com"
{maker_extra}

[announce]
{announce}
"#
        )
    }

    fn err(text: &str) -> String {
        Config::from_toml_str(text).unwrap_err().to_string()
    }

    #[test]
    fn parses_and_builds_the_template() {
        let c = Config::from_toml_str(&toml("[maker.features]\nproto = \"2\"", "")).unwrap();
        let t = c.template().unwrap();
        assert_eq!(t.directions, vec![SwapDirection::new("KAS", "BTC"), SwapDirection::new("BTC", "KAS")]);
        assert_eq!(t.features, vec![Feature { key: "proto".into(), value: "2".into() }]);
        assert_eq!(c.announce.refresh_secs, 60);
        assert_eq!(c.signing_key().unwrap().maker_id().key_type, KeyType::Secp256k1Schnorr);
        assert!(!format!("{c:?}").contains(KEY), "the secret key must not appear in Debug output");
    }

    #[test]
    fn rejects_bad_values() {
        let unknown = err(&toml("", "").replace("kas2btc", "kas2eth"));
        assert!(unknown.contains("unknown swap type `kas2eth`") && unknown.contains("sat2kas"), "{unknown}");
        assert!(err(&toml("", "").replace("kas2btc", "KAS2BTC")).contains("maker.swap_types"));
        assert!(err(&toml("", "").replace("btc2kas", "kas2btc")).contains("twice"));
        assert!(err(&toml("", "").replace("[\"kas2btc\", \"btc2kas\"]", "[]")).contains("1 to 16"));
        assert!(err(&toml("", "").replace(KEY, "abcd")).contains("secret_key_hex"));
        assert!(err(&toml("", "ttl_secs = 300")).contains("ttl_secs"));
        assert!(err(&toml("", "refresh_secs = 5")).contains("refresh_secs"));
        assert!(err(&toml("", "refresh_secs = 180")).contains("refresh_secs"));
        assert!(err(&toml("", "").replace("swap_endpoint = \"swap.example.com\"", "")).contains("swap_endpoint"));
        assert!(err(&toml("", "").replace("http://127.0.0.1:9470", "ws://127.0.0.1:9470")).contains("discovery.url"));
        assert!(err(&toml("unknown = 1", "")).contains("unknown"));
    }

    #[cfg(unix)]
    #[test]
    fn refuses_a_readable_key_file() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("announcer.toml");
        std::fs::write(&path, toml("", "")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(Config::load(&path).unwrap_err().to_string().contains("chmod 600"));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(Config::load(&path).is_ok());
    }
}
