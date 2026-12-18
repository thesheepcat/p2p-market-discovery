//! Simulated makers: "I'm ONLINE" announcements (a random set of swap directions and a swap
//! endpoint), signed with fresh secp256k1 Schnorr keys as satkas makers sign them, and a fleet
//! that refreshes them periodically through random nodes.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use discovery_node::{KeyType, MakerOffline, MakerOnline, MakerSigningKey, SwapDirection};
use rand::Rng;
use rand::seq::SliceRandom;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::cluster::Cluster;

/// Swap directions (taker's side) the simulated makers pick from.
const DIRECTIONS: [(&str, &str); 6] =
    [("KAS", "BTC"), ("BTC", "KAS"), ("KAS", "LN"), ("LN", "KAS"), ("BTC", "LN"), ("LN", "BTC")];

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub struct SimMaker {
    pub key: MakerSigningKey,
    pub hex: String,
    pub sequence: u64,
    endpoint: String,
}

impl SimMaker {
    /// A new maker with a secp256k1 Schnorr key, as a satkas maker (its node key), and a bare
    /// host as swap endpoint, as a satkas maker announces it (no scheme, no port).
    pub fn new(id: usize) -> Self {
        let key = MakerSigningKey::generate(KeyType::Secp256k1Schnorr);
        let hex = key.maker_id().pubkey_hex();
        Self { key, hex, sequence: 0, endpoint: format!("maker-{id}.testbed.local") }
    }

    /// The next announcement: a fresh timestamp, a higher sequence and 1-4 random directions.
    pub fn next_online(&mut self, ttl_ms: u64) -> MakerOnline {
        let mut rng = rand::thread_rng();
        self.sequence += 1;
        let now = now_ms();
        let n = rng.gen_range(1..=4);
        let directions = DIRECTIONS.choose_multiple(&mut rng, n).map(|(f, t)| SwapDirection::new(f, t)).collect();
        MakerOnline {
            version: 1,
            created_at_ms: now,
            expires_at_ms: now + ttl_ms,
            sequence: self.sequence,
            directions,
            swap_endpoint: self.endpoint.clone(),
            ..Default::default()
        }
    }

    pub fn signed_online(&mut self, ttl_ms: u64) -> Vec<u8> {
        let online = self.next_online(ttl_ms);
        self.key.sign_online(online)
    }

    pub fn signed_offline(&mut self) -> Vec<u8> {
        self.sequence += 1;
        self.key.sign_offline(MakerOffline { version: 1, created_at_ms: now_ms(), sequence: self.sequence, ..Default::default() })
    }
}

/// Nodes that may currently be used as publish origins (churn removes stopped nodes).
pub type Origins = Arc<RwLock<Vec<usize>>>;

pub fn pick_origin(origins: &Origins) -> Option<usize> {
    origins.read().unwrap().choose(&mut rand::thread_rng()).copied()
}

#[derive(Default)]
pub struct FleetStats {
    pub published: AtomicU64,
    pub failed: AtomicU64,
}

/// `count` makers refreshing every `refresh` through random origin nodes. The first round is
/// spread over `initial_spread`, later rounds keep each maker's phase.
pub struct Fleet {
    pub makers: Vec<String>,
    pub stats: Arc<FleetStats>,
    task: JoinHandle<()>,
}

pub struct FleetConfig {
    pub count: usize,
    pub refresh: Duration,
    pub ttl: Duration,
    pub initial_spread: Duration,
}

impl Fleet {
    pub fn start(cluster: &Arc<Cluster>, origins: &Origins, cfg: FleetConfig) -> Self {
        let mut makers: Vec<SimMaker> = (0..cfg.count).map(|i| SimMaker::new(1_000_000 + i)).collect();
        let hexes = makers.iter().map(|m| m.hex.clone()).collect();
        let stats = Arc::new(FleetStats::default());
        let (cluster, origins, stats2) = (cluster.clone(), origins.clone(), stats.clone());
        let task = tokio::spawn(async move {
            let start = tokio::time::Instant::now();
            let n = makers.len().max(1);
            // Due times: maker i first at i/n of the spread, then every `refresh`.
            let mut due: Vec<tokio::time::Instant> =
                (0..n).map(|i| start + cfg.initial_spread.mul_f64(i as f64 / n as f64)).collect();
            let limit = Arc::new(Semaphore::new(64));
            loop {
                let now = tokio::time::Instant::now();
                for (i, m) in makers.iter_mut().enumerate() {
                    if due[i] > now {
                        continue;
                    }
                    due[i] += cfg.refresh;
                    let Some(origin) = pick_origin(&origins) else { continue };
                    let envelope = m.signed_online(cfg.ttl.as_millis() as u64);
                    let (cluster, stats, permit) = (cluster.clone(), stats2.clone(), limit.clone().acquire_owned().await);
                    tokio::spawn(async move {
                        let _permit = permit;
                        match cluster.publish(origin, envelope).await {
                            Ok(()) => stats.published.fetch_add(1, Ordering::Relaxed),
                            Err(_) => stats.failed.fetch_add(1, Ordering::Relaxed),
                        };
                    });
                }
                let next = due.iter().min().copied().unwrap_or(now + Duration::from_secs(1));
                tokio::time::sleep_until(next.max(now + Duration::from_millis(5))).await;
            }
        });
        Self { makers: hexes, stats, task }
    }

    pub fn stop(self) {
        self.task.abort();
    }
}
