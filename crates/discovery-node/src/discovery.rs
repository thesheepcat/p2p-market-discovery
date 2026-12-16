//! Peer discovery helpers: the built-in bootstrap list, the known-peers file and dial backoff.
//! Kademlia, Identify and peer exchange are driven from the swarm task (`node.rs`).

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use libp2p::{Multiaddr, PeerId};
use serde::{Deserialize, Serialize};

use crate::mode::{NetworkMode, address_allowed, without_peer_id};

/// Built-in bootstrap list per mode, used when `bootstrap.peers` is empty. No public core nodes
/// exist yet; operators of the first core nodes fill these lists in a release.
pub fn builtin_bootstrap(mode: NetworkMode) -> &'static [&'static str] {
    match mode {
        NetworkMode::Tor => &[],
        NetworkMode::Clearnet => &[],
    }
}

/// Maximum number of peers kept in `peers.json`.
pub const MAX_KNOWN_PEERS: usize = 200;
const MAX_ADDRS_PER_PEER: usize = 4;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KnownPeerRecord {
    peer_id: String,
    addrs: Vec<String>,
    last_seen_ms: u64,
}

#[derive(Debug, Clone)]
pub struct KnownPeer {
    pub addrs: Vec<Multiaddr>,
    pub last_seen_ms: u64,
}

/// Recently good peers, persisted so a restart does not depend only on bootstrap nodes.
#[derive(Debug)]
pub struct KnownPeers {
    path: PathBuf,
    mode: NetworkMode,
    peers: HashMap<PeerId, KnownPeer>,
    dirty: bool,
}

impl KnownPeers {
    /// Loads `path`; a missing or unreadable file yields an empty set. Disallowed addresses are
    /// dropped on load.
    pub fn load(path: &Path, mode: NetworkMode) -> Self {
        let mut peers = HashMap::new();
        match std::fs::read(path) {
            Ok(bytes) => match serde_json::from_slice::<Vec<KnownPeerRecord>>(&bytes) {
                Ok(records) => {
                    for r in records {
                        let Ok(peer) = r.peer_id.parse::<PeerId>() else { continue };
                        let addrs: Vec<Multiaddr> = r
                            .addrs
                            .iter()
                            .filter_map(|a| a.parse::<Multiaddr>().ok())
                            .map(|a| without_peer_id(&a))
                            .filter(|a| address_allowed(mode, a))
                            .take(MAX_ADDRS_PER_PEER)
                            .collect();
                        if !addrs.is_empty() {
                            peers.insert(peer, KnownPeer { addrs, last_seen_ms: r.last_seen_ms });
                        }
                    }
                }
                Err(e) => tracing::warn!(path = %path.display(), error = %e, "ignoring unreadable known-peers file"),
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => tracing::warn!(path = %path.display(), error = %e, "cannot read known-peers file"),
        }
        let mut s = Self { path: path.to_path_buf(), mode, peers, dirty: false };
        s.trim();
        s
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    /// Records a working address of `peer`.
    pub fn record(&mut self, peer: PeerId, addr: &Multiaddr, now_ms: u64) {
        let addr = without_peer_id(addr);
        if !address_allowed(self.mode, &addr) {
            return;
        }
        let entry = self.peers.entry(peer).or_insert_with(|| KnownPeer { addrs: Vec::new(), last_seen_ms: now_ms });
        entry.last_seen_ms = now_ms;
        entry.addrs.retain(|a| a != &addr);
        entry.addrs.insert(0, addr);
        entry.addrs.truncate(MAX_ADDRS_PER_PEER);
        self.dirty = true;
        self.trim();
    }

    pub fn remove(&mut self, peer: &PeerId) {
        if self.peers.remove(peer).is_some() {
            self.dirty = true;
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&PeerId, &KnownPeer)> {
        self.peers.iter()
    }

    fn trim(&mut self) {
        if self.peers.len() <= MAX_KNOWN_PEERS {
            return;
        }
        let mut by_age: Vec<(u64, PeerId)> = self.peers.iter().map(|(p, k)| (k.last_seen_ms, *p)).collect();
        by_age.sort();
        for (_, p) in by_age.into_iter().take(self.peers.len() - MAX_KNOWN_PEERS) {
            self.peers.remove(&p);
        }
        self.dirty = true;
    }

    /// Writes the file if anything changed (atomically, through a temporary file).
    pub fn save(&mut self) -> io::Result<()> {
        if !self.dirty {
            return Ok(());
        }
        let mut records: Vec<KnownPeerRecord> = self
            .peers
            .iter()
            .map(|(p, k)| KnownPeerRecord {
                peer_id: p.to_string(),
                addrs: k.addrs.iter().map(|a| a.to_string()).collect(),
                last_seen_ms: k.last_seen_ms,
            })
            .collect();
        records.sort_by_key(|r| std::cmp::Reverse(r.last_seen_ms));
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(&records).map_err(io::Error::other)?)?;
        std::fs::rename(&tmp, &self.path)?;
        self.dirty = false;
        Ok(())
    }
}

/// Exponential backoff between `min` and `max`.
#[derive(Debug, Clone)]
pub struct Backoff {
    min: Duration,
    max: Duration,
    current: Duration,
    next_at: Instant,
}

impl Backoff {
    pub fn new(min: Duration, max: Duration) -> Self {
        Self { min, max, current: min, next_at: Instant::now() }
    }

    pub fn ready(&self, now: Instant) -> bool {
        now >= self.next_at
    }

    /// Schedules the next attempt after the current delay, then doubles the delay.
    pub fn attempted(&mut self, now: Instant) {
        self.next_at = now + self.current;
        self.current = (self.current * 2).min(self.max);
    }

    /// Whether the next attempt has been allowed for at least `for_` without one being made.
    pub fn idle(&self, now: Instant, for_: Duration) -> bool {
        now >= self.next_at + for_
    }

    pub fn reset(&mut self) {
        self.current = self.min;
    }

    pub fn current(&self) -> Duration {
        self.current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_peers_roundtrip_and_filter() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peers.json");
        let mut k = KnownPeers::load(&path, NetworkMode::Clearnet);
        assert!(k.is_empty());
        let p = PeerId::random();
        k.record(p, &"/ip4/1.2.3.4/tcp/5".parse().unwrap(), 10);
        k.record(PeerId::random(), &"/onion3/vww6ybal4bd7szmgncyruucpgfkqahzddi37ktceo3ah7ngmcopnpyyd:1234".parse().unwrap(), 10);
        assert_eq!(k.len(), 1);
        k.save().unwrap();
        let loaded = KnownPeers::load(&path, NetworkMode::Clearnet);
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded.iter().next().unwrap().1.addrs[0].to_string(), "/ip4/1.2.3.4/tcp/5");
        // The same file in tor mode keeps nothing.
        assert!(KnownPeers::load(&path, NetworkMode::Tor).is_empty());
    }

    #[test]
    fn known_peers_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let mut k = KnownPeers::load(&dir.path().join("p.json"), NetworkMode::Clearnet);
        for i in 0..(MAX_KNOWN_PEERS + 20) {
            k.record(PeerId::random(), &"/ip4/1.2.3.4/tcp/5".parse().unwrap(), i as u64);
        }
        assert_eq!(k.len(), MAX_KNOWN_PEERS);
        assert!(k.iter().all(|(_, p)| p.last_seen_ms >= 20));
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let mut b = Backoff::new(Duration::from_secs(5), Duration::from_secs(300));
        let now = Instant::now();
        assert!(b.ready(now));
        b.attempted(now);
        assert!(!b.ready(now));
        assert!(b.ready(now + Duration::from_secs(5)));
        for _ in 0..10 {
            b.attempted(now);
        }
        assert_eq!(b.current(), Duration::from_secs(300));
        b.reset();
        assert_eq!(b.current(), Duration::from_secs(5));
        let next = now + Duration::from_secs(300);
        assert!(!b.idle(next + Duration::from_secs(59), Duration::from_secs(60)));
        assert!(b.idle(next + Duration::from_secs(60), Duration::from_secs(60)));
    }
}
