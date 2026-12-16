//! A dedicated bootstrap node: joining nodes learn each other's addresses from it, it hangs up
//! after its session length, joins no topic, and the network works without it.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use discovery_node::{KeyType, MakerSigningKey, NoSpamGuard, Node, NodeOptions, SystemClock};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bootstrap_node_introduces_peers_and_hangs_up() {
    init_tracing();
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let mut config = clearnet_config(&dir, port, &[]);
    config.bootstrap_node = true;
    config.bootstrap.session_secs = Some(3);
    let (seed_node, seed) =
        Node::start_with(config, NodeOptions { clock: Arc::new(SystemClock), spam_guard: Arc::new(NoSpamGuard) }).await.unwrap();
    let seed_addr = format!("/ip4/127.0.0.1/tcp/{port}/p2p/{}", seed.peer_id());

    // Every regular node knows only the bootstrap node.
    let mut nodes = Vec::new();
    for _ in 0..8 {
        nodes.push(start_clearnet(std::slice::from_ref(&seed_addr), Arc::new(SystemClock)).await);
    }
    assert!(wait_for_mesh(&nodes, 1, Duration::from_secs(30)).await, "nodes did not mesh through the bootstrap node");

    // They found each other: each has peers besides the bootstrap node.
    let met = wait_for(Duration::from_secs(30), || async {
        for n in &nodes {
            let s = n.handle.status().await.unwrap();
            if s.peers.iter().filter(|p| p.peer != seed.peer_id()).count() < 3 {
                return false;
            }
        }
        true
    })
    .await;
    assert!(met, "regular nodes did not connect to each other");

    // The bootstrap node joins no topic, cannot publish, and hangs up once sessions expire.
    let s = seed.status().await.unwrap();
    assert!(s.bootstrap_node);
    assert_eq!(s.mesh.mesh_peers, 0);
    let stray = MakerSigningKey::generate(KeyType::Ed25519).sign_online(sample_online(seed.now_ms(), 1, 180_000));
    assert!(matches!(seed.publish_signed(stray).await, Err(discovery_node::NodeError::BootstrapNode)));
    let idle = wait_for(Duration::from_secs(20), || async { seed.status().await.unwrap().connected_peers == 0 }).await;
    assert!(idle, "bootstrap node still holds connections: {:?}", seed.status().await.unwrap().peers.len());
    let m = seed.metrics().render();
    assert!(m.contains("market_discovery_bootstrap_sessions_total{end=\"expired\"}"), "{m}");

    // Announcements propagate among the regular nodes without it.
    let maker = MakerSigningKey::generate(KeyType::Ed25519);
    let hex = maker.maker_id().pubkey_hex();
    let now = nodes[0].handle.now_ms();
    nodes[0].handle.publish_signed(maker.sign_online(sample_online(now, 1, 180_000))).await.unwrap();
    let everywhere = wait_for(Duration::from_secs(10), || async { holders(&nodes, &hex, 1).await == nodes.len() }).await;
    assert!(everywhere, "announcement did not reach every node");
    assert!(seed.online_makers().await.unwrap().is_empty());

    for n in nodes {
        n.stop().await;
    }
    seed_node.shutdown().await.unwrap();
}
