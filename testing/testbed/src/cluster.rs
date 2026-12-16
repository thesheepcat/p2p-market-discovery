//! Talking to the nodes through their API sockets: cached clients, status, metrics, and an event
//! tracker that timestamps when each node lists or drops a watched maker.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use futures::StreamExt;
use p2p_market_discovery::pb;
use tokio::task::JoinHandle;

use crate::layout::{NodeSpec, Testbed};

const CALL_TIMEOUT: Duration = Duration::from_secs(5);

/// Cached API clients, one per node; a failed call drops the client so the next one reconnects
/// (and re-reads the cookie, which changes when a node restarts).
pub struct Cluster {
    pub tb: Testbed,
    clients: Mutex<HashMap<usize, p2p_market_discovery::Client>>,
}

impl Cluster {
    pub fn new(tb: &Testbed) -> Arc<Self> {
        Arc::new(Self { tb: tb.clone(), clients: Mutex::new(HashMap::new()) })
    }

    pub fn node(&self, index: usize) -> &NodeSpec {
        &self.tb.nodes[index]
    }

    pub async fn client(&self, index: usize) -> Result<p2p_market_discovery::Client> {
        if let Some(c) = self.clients.lock().unwrap().get(&index) {
            return Ok(c.clone());
        }
        let node = &self.tb.nodes[index];
        let cookie = std::fs::read_to_string(self.tb.cookie(node)).with_context(|| format!("{}: no cookie yet", node.name))?;
        let c = tokio::time::timeout(CALL_TIMEOUT, p2p_market_discovery::connect(&self.tb.socket(node), cookie.trim()))
            .await
            .map_err(|_| anyhow!("{}: connect timed out", node.name))?
            .map_err(|e| anyhow!("{}: {e}", node.name))?;
        self.clients.lock().unwrap().insert(index, c.clone());
        Ok(c)
    }

    pub fn forget(&self, index: usize) {
        self.clients.lock().unwrap().remove(&index);
    }

    pub async fn status(&self, index: usize) -> Result<pb::NodeStatus> {
        let mut c = self.client(index).await?;
        match tokio::time::timeout(CALL_TIMEOUT, c.status(pb::Empty {})).await {
            Ok(Ok(r)) => Ok(r.into_inner()),
            Ok(Err(e)) => {
                self.forget(index);
                Err(anyhow!("{}: {e}", self.tb.nodes[index].name))
            }
            Err(_) => {
                self.forget(index);
                Err(anyhow!("{}: status timed out", self.tb.nodes[index].name))
            }
        }
    }

    pub async fn metrics(&self, index: usize) -> Result<Metrics> {
        let mut c = self.client(index).await?;
        match tokio::time::timeout(CALL_TIMEOUT, c.metrics(pb::Empty {})).await {
            Ok(Ok(r)) => Ok(Metrics::parse(&r.into_inner().openmetrics)),
            Ok(Err(e)) => {
                self.forget(index);
                Err(anyhow!("{}: {e}", self.tb.nodes[index].name))
            }
            Err(_) => {
                self.forget(index);
                Err(anyhow!("{}: metrics timed out", self.tb.nodes[index].name))
            }
        }
    }

    pub async fn publish(&self, index: usize, envelope: Vec<u8>) -> Result<()> {
        let mut c = self.client(index).await?;
        match tokio::time::timeout(CALL_TIMEOUT, c.publish_signed(pb::PublishSignedRequest { envelope })).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => {
                if matches!(e.code(), tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::Unauthenticated) {
                    self.forget(index);
                }
                Err(anyhow!("{}: {}", self.tb.nodes[index].name, e.message()))
            }
            Err(_) => {
                self.forget(index);
                Err(anyhow!("{}: publish timed out", self.tb.nodes[index].name))
            }
        }
    }

    /// Statuses of `indices`, `None` for nodes that do not answer.
    pub async fn statuses(&self, indices: &[usize]) -> Vec<Option<pb::NodeStatus>> {
        futures::future::join_all(indices.iter().map(|&i| async move { self.status(i).await.ok() })).await
    }

    pub async fn all_metrics(&self, indices: &[usize]) -> Vec<Option<Metrics>> {
        futures::future::join_all(indices.iter().map(|&i| async move { self.metrics(i).await.ok() })).await
    }

    /// Online makers listed by a node, from its status.
    pub fn online_makers(&self, s: &pb::NodeStatus) -> u64 {
        s.online_makers
    }

    pub fn mesh_peers(&self, s: &pb::NodeStatus) -> u32 {
        s.mesh.map(|m| m.mesh_peers).unwrap_or(0)
    }

    /// Whether a node is connected well enough for measurements: at least
    /// `min(min_peers, running - 1)` peers and a non-empty mesh on the makers topic.
    pub fn is_ready(&self, s: &pb::NodeStatus, running: usize) -> bool {
        let want = self.tb.min_peers.min(running.saturating_sub(1)) as u32;
        s.connected_peers >= want && self.mesh_peers(s) >= 1
    }

    /// Waits until every node in `indices` answers and is ready. Prints progress.
    pub async fn wait_ready(&self, indices: &[usize], timeout: Duration) -> Result<Duration> {
        let start = Instant::now();
        let mut last_print = Instant::now() - Duration::from_secs(10);
        loop {
            let statuses = self.statuses(indices).await;
            let up = statuses.iter().filter(|s| s.is_some()).count();
            let ready = statuses.iter().flatten().filter(|s| self.is_ready(s, indices.len())).count();
            if ready == indices.len() {
                eprintln!("  {ready}/{} nodes ready after {:.1} s", indices.len(), start.elapsed().as_secs_f64());
                return Ok(start.elapsed());
            }
            if last_print.elapsed() >= Duration::from_secs(5) {
                eprintln!("  waiting: {up}/{} answering, {ready} ready ({:.0} s)", indices.len(), start.elapsed().as_secs_f64());
                last_print = Instant::now();
            }
            if start.elapsed() > timeout {
                let missing: Vec<String> = indices
                    .iter()
                    .zip(&statuses)
                    .filter(|(_, s)| !s.as_ref().is_some_and(|s| self.is_ready(s, indices.len())))
                    .map(|(&i, s)| match s {
                        None => format!("{} (no answer)", self.tb.nodes[i].name),
                        Some(s) => {
                            format!("{} ({} peers, mesh {})", self.tb.nodes[i].name, s.connected_peers, self.mesh_peers(s))
                        }
                    })
                    .take(10)
                    .collect();
                return Err(anyhow!("nodes not ready after {:?}: {}", timeout, missing.join(", ")));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

// ---- metrics -----------------------------------------------------------------------------------

/// One sample: metric name, labels, value.
pub type Sample = (String, Vec<(String, String)>, f64);

/// The samples of a node's OpenMetrics text that the scenarios use.
#[derive(Debug, Clone, Default)]
pub struct Metrics {
    pub samples: Vec<Sample>,
}

impl Metrics {
    pub fn parse(text: &str) -> Self {
        let mut samples = Vec::new();
        for line in text.lines() {
            if line.starts_with('#') || line.is_empty() {
                continue;
            }
            let Some((head, value)) = line.rsplit_once(' ') else { continue };
            let Ok(value) = value.parse::<f64>() else { continue };
            let (name, labels) = match head.split_once('{') {
                Some((n, rest)) => (n.to_string(), parse_labels(rest.trim_end_matches('}'))),
                None => (head.to_string(), Vec::new()),
            };
            samples.push((name, labels, value));
        }
        Self { samples }
    }

    /// Sum of the samples named `name` whose labels include every `(key, value)` in `filter`.
    pub fn sum(&self, name: &str, filter: &[(&str, &str)]) -> f64 {
        self.samples
            .iter()
            .filter(|(n, labels, _)| n == name && filter.iter().all(|(k, v)| labels.iter().any(|(lk, lv)| lk == k && lv == v)))
            .map(|(_, _, v)| v)
            .sum()
    }

    pub fn bytes_in(&self) -> f64 {
        self.sum("libp2p_bandwidth_bytes_total", &[("direction", "Inbound")])
    }

    pub fn bytes_out(&self) -> f64 {
        self.sum("libp2p_bandwidth_bytes_total", &[("direction", "Outbound")])
    }

    pub fn rss(&self) -> f64 {
        self.sum("process_resident_memory_bytes", &[])
    }

    pub fn validation(&self, outcome: &str) -> f64 {
        self.sum("market_discovery_validation_total", &[("outcome", outcome)])
    }
}

fn parse_labels(s: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut rest = s;
    while let Some((k, after)) = rest.split_once("=\"") {
        let Some(end) = after.find('"') else { break };
        out.push((k.trim_start_matches(',').trim().to_string(), after[..end].to_string()));
        rest = &after[end + 1..];
    }
    out
}

// ---- event tracking ----------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Arrival {
    /// The node lists the maker with this announcement sequence (online or updated).
    Online(u64),
    /// The maker left the node's list without announcing it (expired or evicted).
    Expired,
    /// The maker left the node's list because it announced MakerOffline.
    Offline,
}

#[derive(Default)]
struct TrackerState {
    watched: HashSet<String>,
    /// (maker hex, arrival) -> node index -> first time seen.
    arrivals: HashMap<(String, Arrival), HashMap<usize, Instant>>,
}

/// Follows the Events stream of every node and records when watched makers' announcements arrive.
pub struct Tracker {
    state: Arc<Mutex<TrackerState>>,
    stop: Arc<AtomicBool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    pub lagged: Arc<AtomicU64>,
    pub reconnects: Arc<AtomicU64>,
    /// Nodes whose event stream is currently open.
    streaming: Arc<Mutex<HashSet<usize>>>,
}

impl Tracker {
    /// Starts one follower per node in `indices`; followers reconnect when a node restarts.
    pub fn start(cluster: &Arc<Cluster>, indices: &[usize]) -> Arc<Self> {
        let state = Arc::new(Mutex::new(TrackerState::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let lagged = Arc::new(AtomicU64::new(0));
        let reconnects = Arc::new(AtomicU64::new(0));
        let streaming = Arc::new(Mutex::new(HashSet::new()));
        let tasks = indices
            .iter()
            .map(|&i| {
                let (cluster, state, stop, lagged, reconnects, streaming) =
                    (cluster.clone(), state.clone(), stop.clone(), lagged.clone(), reconnects.clone(), streaming.clone());
                tokio::spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        let stream = async {
                            let mut c = cluster.client(i).await?;
                            let s = c.events(pb::EventsRequest { filter: None }).await?.into_inner();
                            anyhow::Ok(s)
                        };
                        let mut stream = match stream.await {
                            Ok(s) => s,
                            Err(_) => {
                                cluster.forget(i);
                                tokio::time::sleep(Duration::from_millis(300)).await;
                                continue;
                            }
                        };
                        streaming.lock().unwrap().insert(i);
                        while let Some(item) = stream.next().await {
                            let now = Instant::now();
                            let Ok(ev) = item else { break };
                            let (maker, arrival) = match ev.kind {
                                Some(pb::node_event::Kind::MakerOnline(m)) | Some(pb::node_event::Kind::MakerUpdated(m)) => {
                                    let seq = m.announcement.as_ref().map(|a| a.sequence).unwrap_or(0);
                                    (m.maker_pubkey_hex, Arrival::Online(seq))
                                }
                                Some(pb::node_event::Kind::MakerOffline(r)) => {
                                    let a = if r.reason == pb::maker_went_offline::Reason::Announced as i32 {
                                        Arrival::Offline
                                    } else {
                                        Arrival::Expired
                                    };
                                    (r.maker_pubkey_hex, a)
                                }
                                Some(pb::node_event::Kind::Lagged(l)) => {
                                    lagged.fetch_add(l.missed, Ordering::Relaxed);
                                    continue;
                                }
                                _ => continue,
                            };
                            let mut st = state.lock().unwrap();
                            if st.watched.contains(&maker) {
                                st.arrivals.entry((maker, arrival)).or_default().entry(i).or_insert(now);
                            }
                        }
                        streaming.lock().unwrap().remove(&i);
                        cluster.forget(i);
                        reconnects.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(300)).await;
                    }
                })
            })
            .collect();
        Arc::new(Self { state, stop, tasks: Mutex::new(tasks), lagged, reconnects, streaming })
    }

    pub fn watch(&self, maker_hex: &str) {
        self.state.lock().unwrap().watched.insert(maker_hex.to_string());
    }

    pub fn unwatch(&self, maker_hex: &str) {
        let mut st = self.state.lock().unwrap();
        st.watched.remove(maker_hex);
        st.arrivals.retain(|(m, _), _| m != maker_hex);
    }

    /// Node -> first time the node reported `arrival` for `maker_hex`.
    pub fn arrivals(&self, maker_hex: &str, arrival: Arrival) -> HashMap<usize, Instant> {
        self.state.lock().unwrap().arrivals.get(&(maker_hex.to_string(), arrival)).cloned().unwrap_or_default()
    }

    pub fn streaming_count(&self, indices: &[usize]) -> usize {
        let s = self.streaming.lock().unwrap();
        indices.iter().filter(|i| s.contains(i)).count()
    }

    /// Waits until the event streams of `indices` are open (so no arrival is missed).
    pub async fn wait_streaming(&self, indices: &[usize], timeout: Duration) -> Result<()> {
        let start = Instant::now();
        while self.streaming_count(indices) < indices.len() {
            if start.elapsed() > timeout {
                return Err(anyhow!("only {}/{} event streams open", self.streaming_count(indices), indices.len()));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    /// Waits until every node in `expected` reported `arrival` for `maker_hex`, or `timeout`.
    pub async fn wait_coverage(&self, maker_hex: &str, arrival: Arrival, expected: &[usize], deadline: Instant) -> bool {
        loop {
            let got = self.arrivals(maker_hex, arrival);
            if expected.iter().all(|i| got.contains_key(i)) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
        for t in self.tasks.lock().unwrap().drain(..) {
            t.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_openmetrics() {
        let text = "# TYPE libp2p_bandwidth_bytes counter\n# UNIT libp2p_bandwidth_bytes bytes\n\
            libp2p_bandwidth_bytes_total{protocols=\"/ip4/tcp\",direction=\"Inbound\"} 120\n\
            libp2p_bandwidth_bytes_total{protocols=\"/ip4/tcp\",direction=\"Outbound\"} 80\n\
            libp2p_bandwidth_bytes_total{protocols=\"/ip6/tcp\",direction=\"Inbound\"} 5\n\
            process_resident_memory_bytes 1048576\n\
            market_discovery_validation_total{outcome=\"reject\",step=\"signature\"} 3\n# EOF\n";
        let m = Metrics::parse(text);
        assert_eq!(m.bytes_in(), 125.0);
        assert_eq!(m.bytes_out(), 80.0);
        assert_eq!(m.rss(), 1048576.0);
        assert_eq!(m.validation("reject"), 3.0);
        assert_eq!(m.validation("accept"), 0.0);
    }
}
