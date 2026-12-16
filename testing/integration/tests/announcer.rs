//! p2p-market-announcer against real nodes: it announces a maker through a daemon's JSON-RPC API,
//! retries while that node has no peers (a node joining later still gets the first
//! announcement), and announces the maker offline when it stops. A configuration the network
//! would refuse stops it at startup.

use std::time::Duration;

use discovery_integration_tests::free_port;
use discovery_node::{Config, MakerEvent, Node, NodeEvent, NodeHandle, RemovalReason};
use p2p_market_announcer::config::Config as AnnouncerConfig;
use p2p_market_discovery::jsonrpc::JsonRpcServer;
use tokio::sync::oneshot;

const SECRET: &str = "0707070707070707070707070707070707070707070707070707070707070707";

fn announcer_config(url: &str, cookie_file: &std::path::Path, swap_endpoint: &str) -> AnnouncerConfig {
    AnnouncerConfig::from_toml_str(&format!(
        r#"
[discovery]
url = "{url}"
cookie_file = "{}"

[maker]
key_type = "ed25519"
secret_key_hex = "{SECRET}"
swap_types = ["kas2btc", "btc2kas"]
swap_endpoint = "{swap_endpoint}"
[maker.features]
proto = "2"

[announce]
refresh_secs = 30
ttl_secs = 60
retry_secs = 1
"#,
        cookie_file.display()
    ))
    .unwrap()
}

async fn wait_for_maker(handle: &NodeHandle, timeout: Duration) -> Option<discovery_node::StoredMaker> {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if let Some(m) = handle.online_makers().await.unwrap().into_iter().next() {
            return Some(m);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_retries_and_goes_offline() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let port_a = free_port();
    let (node_a, handle_a) =
        Node::start(Config::clearnet_for_tests(dir_a.path(), format!("127.0.0.1:{port_a}").parse().unwrap())).await.unwrap();
    let cookie = p2p_market_discovery::write_cookie(dir_a.path()).unwrap();
    let server = JsonRpcServer::start(handle_a.clone(), "127.0.0.1:0".parse().unwrap(), Some(cookie), vec![]).await.unwrap();
    let url = format!("http://{}", server.local_addr());

    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let config = announcer_config(&url, &dir_a.path().join(".cookie"), "swap.example.com");
    let announcer = tokio::spawn(p2p_market_announcer::run(config, async {
        let _ = stop_rx.await;
    }));

    // Node A has no peers: it stores the announcement, but the publish fails and is retried.
    let on_a = wait_for_maker(&handle_a, Duration::from_secs(10)).await.expect("node A lists the maker");
    assert_eq!(on_a.online.directions.len(), 2);
    assert_eq!(on_a.online.features[0].key, "proto");

    // A node joining later receives that same announcement through the retries, well before the
    // next refresh (30 s).
    let mut cfg_b = Config::clearnet_for_tests(dir_b.path(), format!("127.0.0.1:{}", free_port()).parse().unwrap());
    cfg_b.bootstrap.peers = vec![format!("/ip4/127.0.0.1/tcp/{port_a}/p2p/{}", handle_a.peer_id())];
    let (node_b, handle_b) = Node::start(cfg_b).await.unwrap();
    let mut events_b = handle_b.events();
    let on_b = wait_for_maker(&handle_b, Duration::from_secs(25)).await.expect("node B lists the maker");
    assert_eq!(on_b.maker, on_a.maker);
    assert_eq!(on_b.online.sequence, on_a.online.sequence, "node B got the retried first announcement");
    assert!(on_b.serves("KAS", "BTC") && on_b.serves("BTC", "KAS"));

    // Stopping the announcer takes the maker off node B's list.
    stop_tx.send(()).unwrap();
    announcer.await.unwrap().unwrap();
    let offline = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(NodeEvent::Maker(MakerEvent::Offline { maker, reason })) = events_b.recv().await {
                break (maker, reason);
            }
        }
    })
    .await
    .expect("node B hears the maker go offline");
    assert_eq!(offline, (on_a.maker, RemovalReason::Announced));
    assert!(handle_b.online_makers().await.unwrap().is_empty());

    server.stop().await;
    node_b.shutdown().await.unwrap();
    node_a.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refuses_an_announcement_the_network_would_refuse() {
    let dir = tempfile::tempdir().unwrap();
    let (node, handle) =
        Node::start(Config::clearnet_for_tests(dir.path(), format!("127.0.0.1:{}", free_port()).parse().unwrap())).await.unwrap();
    let cookie = p2p_market_discovery::write_cookie(dir.path()).unwrap();
    let server = JsonRpcServer::start(handle.clone(), "127.0.0.1:0".parse().unwrap(), Some(cookie), vec![]).await.unwrap();

    // An onion swap endpoint on a clearnet network.
    let onion = format!("{}.onion", discovery_node::mode::onion3_label_for_pubkey(&[9; 32]));
    let config = announcer_config(&format!("http://{}", server.local_addr()), &dir.path().join(".cookie"), &onion);
    let err = tokio::time::timeout(Duration::from_secs(10), p2p_market_announcer::run(config, std::future::pending()))
        .await
        .expect("fails at startup")
        .unwrap_err()
        .to_string();
    assert!(err.contains("would refuse") && err.contains("swap_endpoint"), "{err}");
    assert!(handle.online_makers().await.unwrap().is_empty());

    server.stop().await;
    node.shutdown().await.unwrap();
}
