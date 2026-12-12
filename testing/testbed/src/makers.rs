//! Simulated makers: satkas-shaped books (the `server_ping` sides), signed with fresh Ed25519 or
//! secp256k1 Schnorr keys, and a fleet that refreshes them periodically through random nodes.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use offer_node::{Cancel, KeyType, MakerBook, MakerSigningKey, PriceLevel, SideBook};
use rand::Rng;
use rand::seq::SliceRandom;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::cluster::Cluster;

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub struct SimMaker {
    pub key: MakerSigningKey,
    pub hex: String,
    pub sequence: u64,
    /// Mid price in satoshi per KAS (the unit satkas quotes in), random-walked per refresh.
    mid: f64,
    endpoint: String,
}

impl SimMaker {
    /// A new maker; even ids get secp256k1 Schnorr keys (satkas node keys), odd ids Ed25519.
    pub fn new(id: usize) -> Self {
        let key_type = if id.is_multiple_of(2) { KeyType::Secp256k1Schnorr } else { KeyType::Ed25519 };
        let key = MakerSigningKey::generate(key_type);
        let hex = key.maker_id().pubkey_hex();
        let mid = rand::thread_rng().gen_range(800.0..1200.0);
        Self { key, hex, sequence: 0, mid, endpoint: format!("http://maker-{id}.testbed.local:8080") }
    }

    /// The next book: a fresh timestamp, a higher sequence and slightly moved prices.
    pub fn next_book(&mut self, market: &str, ttl_ms: u64) -> MakerBook {
        let mut rng = rand::thread_rng();
        self.sequence += 1;
        self.mid *= 1.0 + rng.gen_range(-0.002..0.002);
        let now = now_ms();
        let level = |price: f64, rng: &mut rand::rngs::ThreadRng| {
            let min = rng.gen_range(1_000..10_000u64);
            PriceLevel { price: price.round().max(1.0) as u64, min_amount: min, max_amount: min * rng.gen_range(10..100u64) }
        };
        let side = |swap_type: &str, factor: f64, rng: &mut rand::rngs::ThreadRng| SideBook {
            swap_type: swap_type.into(),
            levels: (0..rng.gen_range(1..=3)).map(|i| level(self.mid * (factor + 0.003 * i as f64), rng)).collect(),
        };
        let mut sides = vec![side("sat2kas", 1.01, &mut rng), side("kas2sat", 0.99, &mut rng)];
        if rng.gen_bool(0.5) {
            sides.push(side("btc2kas", 1.012, &mut rng));
            sides.push(side("kas2btc", 0.988, &mut rng));
        }
        MakerBook {
            version: 1,
            market: market.into(),
            created_at_ms: now,
            expires_at_ms: now + ttl_ms,
            sequence: self.sequence,
            sides,
            swap_endpoint: self.endpoint.clone(),
            ..Default::default()
        }
    }

    pub fn signed_book(&mut self, market: &str, ttl_ms: u64) -> Vec<u8> {
        let book = self.next_book(market, ttl_ms);
        self.key.sign_book(book)
    }

    pub fn signed_cancel(&mut self, market: &str) -> Vec<u8> {
        self.sequence += 1;
        self.key.sign_cancel(Cancel {
            version: 1,
            market: market.into(),
            created_at_ms: now_ms(),
            sequence: self.sequence,
            ..Default::default()
        })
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
            let market = cluster.tb.market.clone();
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
                    let envelope = m.signed_book(&market, cfg.ttl.as_millis() as u64);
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
