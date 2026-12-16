#![allow(dead_code)]

use std::future::Future;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::{Duration, Instant};

use discovery_node::{Clock, Config, MakerOnline, Multiaddr, NoSpamGuard, Node, NodeHandle, NodeOptions, SwapDirection};
use tempfile::TempDir;

pub fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "warn".into()))
        .with_test_writer()
        .try_init();
}

pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

pub struct TestNode {
    pub node: Option<Node>,
    pub handle: NodeHandle,
    pub addr: Multiaddr,
    pub dir: TempDir,
}

impl TestNode {
    /// Full dialable address with `/p2p/<peer id>`.
    pub fn p2p_addr(&self) -> String {
        format!("{}/p2p/{}", self.addr, self.handle.peer_id())
    }

    pub async fn stop(mut self) {
        if let Some(n) = self.node.take() {
            n.shutdown().await.unwrap();
        }
    }
}

pub fn clearnet_config(dir: &TempDir, port: u16, bootstrap: &[String]) -> Config {
    let listen: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut config = Config::clearnet_for_tests(dir.path(), listen);
    config.bootstrap.peers = bootstrap.to_vec();
    config
}

pub async fn start_clearnet(bootstrap: &[String], clock: Arc<dyn Clock>) -> TestNode {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let config = clearnet_config(&dir, port, bootstrap);
    let (node, handle) = Node::start_with(config, NodeOptions { clock, spam_guard: Arc::new(NoSpamGuard) }).await.unwrap();
    let addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap();
    TestNode { node: Some(node), handle, addr, dir }
}

/// Starts `n` nodes; node 0 is the bootstrap node, node i also bootstraps from up to two random
/// earlier nodes so the graph is connected quickly.
pub async fn start_network(n: usize, clock: Arc<dyn Clock>) -> Vec<TestNode> {
    use rand::seq::SliceRandom;
    let mut nodes: Vec<TestNode> = Vec::with_capacity(n);
    for i in 0..n {
        let mut boot: Vec<String> = Vec::new();
        if i > 0 {
            boot.push(nodes[0].p2p_addr());
            let mut earlier: Vec<String> = nodes[1..i].iter().map(|t| t.p2p_addr()).collect();
            earlier.shuffle(&mut rand::thread_rng());
            boot.extend(earlier.into_iter().take(2));
        }
        nodes.push(start_clearnet(&boot, clock.clone()).await);
    }
    nodes
}

pub async fn wait_for<F, Fut>(timeout: Duration, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if check().await {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Waits until every node has at least `min` mesh peers on the makers topic.
pub async fn wait_for_mesh(nodes: &[TestNode], min: usize, timeout: Duration) -> bool {
    wait_for(timeout, || async {
        for n in nodes {
            if n.handle.status().await.unwrap().mesh.mesh_peers < min {
                return false;
            }
        }
        true
    })
    .await
}

/// A `MakerOnline` serving KAS->BTC and BTC->KAS; the maker fields are filled when signing.
pub fn sample_online(now_ms: u64, sequence: u64, ttl_ms: u64) -> MakerOnline {
    MakerOnline {
        version: 1,
        created_at_ms: now_ms,
        expires_at_ms: now_ms + ttl_ms,
        sequence,
        directions: vec![SwapDirection::new("KAS", "BTC"), SwapDirection::new("BTC", "KAS")],
        swap_endpoint: "swap.example.com".into(),
        ..Default::default()
    }
}

/// Number of nodes that list `maker_hex` online with announcement `sequence`.
pub async fn holders(nodes: &[TestNode], maker_hex: &str, sequence: u64) -> usize {
    let mut n = 0;
    for t in nodes {
        let makers = t.handle.online_makers().await.unwrap();
        if makers.iter().any(|m| m.maker.pubkey_hex() == maker_hex && m.online.sequence == sequence) {
            n += 1;
        }
    }
    n
}
