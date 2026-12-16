//! Prometheus metrics: libp2p's own metrics plus validation, maker-list and connectivity counters,
//! served as OpenMetrics text on a loopback-only HTTP endpoint.

use std::net::SocketAddr;
use std::sync::Arc;

use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

type Labels = Vec<(String, String)>;

#[derive(Clone)]
pub struct NodeMetrics {
    pub libp2p: Arc<libp2p::metrics::Metrics>,
    validation: Family<Labels, Counter>,
    published: Family<Labels, Counter>,
    maker_events: Family<Labels, Counter>,
    rotations: Family<Labels, Counter>,
    bootstrap_sessions: Family<Labels, Counter>,
    connections_denied: Counter,
    online_makers: Gauge,
    connected_peers: Gauge,
    outbound_peers: Gauge,
    resident_memory: Gauge,
    registry: Arc<Registry>,
}

impl NodeMetrics {
    pub fn new() -> Self {
        Self::new_with(|_| ()).0
    }

    /// Creates the metrics, letting `extra` register more metrics in the same registry first
    /// (the swarm builder adds libp2p's bandwidth counters this way).
    pub fn new_with<R>(extra: impl FnOnce(&mut Registry) -> R) -> (Self, R) {
        let mut registry = Registry::default();
        let extra_out = extra(&mut registry);
        let resident_memory = Gauge::default();
        registry.register(
            "process_resident_memory_bytes",
            "Resident memory of the node process (Linux only, 0 elsewhere)",
            resident_memory.clone(),
        );
        let libp2p = Arc::new(libp2p::metrics::Metrics::new(&mut registry));
        let sub = registry.sub_registry_with_prefix("market_discovery");
        let validation = Family::<Labels, Counter>::default();
        sub.register("validation", "Validated messages by outcome and failed step", validation.clone());
        let published = Family::<Labels, Counter>::default();
        sub.register("published", "Locally published messages by result", published.clone());
        let maker_events = Family::<Labels, Counter>::default();
        sub.register(
            "maker_events",
            "Maker list changes by kind (online, updated, offline_announced, expired, evicted)",
            maker_events.clone(),
        );
        let rotations = Family::<Labels, Counter>::default();
        sub.register("rotations", "Outbound peer rotations by result", rotations.clone());
        let bootstrap_sessions = Family::<Labels, Counter>::default();
        sub.register(
            "bootstrap_sessions",
            "Bootstrap node: sessions ended by the node, by reason (expired, evicted)",
            bootstrap_sessions.clone(),
        );
        let connections_denied = Counter::default();
        sub.register("connections_denied", "Incoming connections refused (limits, block list)", connections_denied.clone());
        let online_makers = Gauge::default();
        sub.register("online_makers", "Makers in the local list of online makers", online_makers.clone());
        let connected_peers = Gauge::default();
        sub.register("connected_peers", "Connected peers", connected_peers.clone());
        let outbound_peers = Gauge::default();
        sub.register("outbound_peers", "Connected peers this node dialed", outbound_peers.clone());
        let metrics = Self {
            libp2p,
            validation,
            published,
            maker_events,
            rotations,
            bootstrap_sessions,
            connections_denied,
            online_makers,
            connected_peers,
            outbound_peers,
            resident_memory,
            registry: Arc::new(registry),
        };
        (metrics, extra_out)
    }

    pub fn validation(&self, outcome: &str, step: &str) {
        self.validation.get_or_create(&vec![("outcome".into(), outcome.into()), ("step".into(), step.into())]).inc();
    }

    pub fn published(&self, result: &str) {
        self.published.get_or_create(&vec![("result".into(), result.into())]).inc();
    }

    pub fn maker_event(&self, kind: &str) {
        self.maker_events.get_or_create(&vec![("kind".into(), kind.into())]).inc();
    }

    pub fn rotation(&self, result: &str) {
        self.rotations.get_or_create(&vec![("result".into(), result.into())]).inc();
    }

    pub fn bootstrap_session(&self, end: &str) {
        self.bootstrap_sessions.get_or_create(&vec![("end".into(), end.into())]).inc();
    }

    pub fn connection_denied(&self) {
        self.connections_denied.inc();
    }

    pub fn set_online_makers(&self, n: usize) {
        self.online_makers.set(n as i64);
    }

    pub fn set_peers(&self, connected: usize, outbound: usize) {
        self.connected_peers.set(connected as i64);
        self.outbound_peers.set(outbound as i64);
    }

    /// The registry rendered as OpenMetrics text.
    pub fn render(&self) -> String {
        self.resident_memory.set(resident_memory_bytes().unwrap_or(0) as i64);
        let mut out = String::new();
        let _ = encode(&mut out, &self.registry);
        out
    }
}

/// `VmRSS` of this process from `/proc/self/status`.
fn resident_memory_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmRSS:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

impl Default for NodeMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Serves `GET /metrics` (any path, in fact) on `addr`, which the config check keeps on loopback.
pub async fn serve(addr: SocketAddr, metrics: NodeMetrics) -> std::io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "metrics endpoint listening");
    Ok(tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else { continue };
            let metrics = metrics.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let mut read = 0;
                // Read the request head (bounded), ignore its content.
                while read < buf.len() {
                    match tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut buf[read..])).await {
                        Ok(Ok(0)) | Err(_) | Ok(Err(_)) => break,
                        Ok(Ok(n)) => {
                            read += n;
                            if buf[..read].windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                        }
                    }
                }
                let body = metrics.render();
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/openmetrics-text; version=1.0.0; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(body.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    }))
}
