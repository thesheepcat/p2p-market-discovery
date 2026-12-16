//! Daemon API over a Unix socket: cookie authentication, publishing an externally signed
//! `MakerOnline` (signed the way a Python/coincurve client signs), reading the list of online
//! makers and the event stream.

use std::net::SocketAddr;
use std::time::Duration;

use discovery_integration_tests::{free_port, sign_like_python};
use discovery_node::{Config, Node};
use p2p_market_discovery::pb;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn daemon_api_roundtrip() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let port_a = free_port();
    let listen_a: SocketAddr = format!("127.0.0.1:{port_a}").parse().unwrap();
    let cfg_a = Config::clearnet_for_tests(dir_a.path(), listen_a);
    let (node_a, handle_a) = Node::start(cfg_a.clone()).await.unwrap();

    let mut cfg_b = Config::clearnet_for_tests(dir_b.path(), format!("127.0.0.1:{}", free_port()).parse().unwrap());
    cfg_b.bootstrap.peers = vec![format!("/ip4/127.0.0.1/tcp/{port_a}/p2p/{}", handle_a.peer_id())];
    let (node_b, handle_b) = Node::start(cfg_b).await.unwrap();

    let socket = cfg_a.api_socket_path();
    let cookie = p2p_market_discovery::write_cookie(dir_a.path()).unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn({
        let socket = socket.clone();
        let cookie = cookie.clone();
        async move {
            p2p_market_discovery::serve(handle_a, &socket, Some(cookie), async {
                let _ = stop_rx.await;
            })
            .await
        }
    });
    for _ in 0..100 {
        if socket.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(std::fs::metadata(dir_a.path().join(".cookie")).unwrap().permissions().mode() & 0o777, 0o600);
    }

    // Wrong cookie is refused.
    let mut bad = p2p_market_discovery::connect(&socket, "nope").await.unwrap();
    let err = bad.status(pb::Empty {}).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    let mut client = p2p_market_discovery::connect(&socket, &cookie).await.unwrap();
    // Wait for the two nodes to mesh.
    let mut meshed = false;
    for _ in 0..200 {
        let s = client.status(pb::Empty {}).await.unwrap().into_inner();
        if s.mesh.is_some_and(|m| m.mesh_peers >= 1) {
            meshed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(meshed);

    let mut events = client.events(pb::EventsRequest { filter: None }).await.unwrap().into_inner();
    let now = handle_b.now_ms();
    let (envelope, maker_hex) = sign_like_python(&[0x21; 32], now);
    client.publish_signed(pb::PublishSignedRequest { envelope }).await.unwrap();

    // The event stream reports the maker coming online, with its announcement.
    let added = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = events.message().await.unwrap().unwrap();
            if let Some(pb::node_event::Kind::MakerOnline(m)) = ev.kind {
                return m;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(added.maker_pubkey_hex, maker_hex);
    let announcement = added.announcement.unwrap();
    assert_eq!(announcement.swap_endpoint, "swap.example.com");
    let directions: Vec<String> = announcement.directions.iter().map(|d| d.to_string()).collect();
    assert_eq!(directions, ["KAS->BTC", "LN->KAS"]);

    // Online makers with and without a direction filter (taker's side).
    let filter = |from: &str, to: &str| pb::OnlineMakersRequest {
        filter: Some(pb::DirectionFilter { from_asset: from.into(), to_asset: to.into() }),
    };
    let all = client.online_makers(pb::OnlineMakersRequest { filter: None }).await.unwrap().into_inner();
    assert_eq!(all.makers.len(), 1);
    assert_eq!(client.online_makers(filter("LN", "")).await.unwrap().into_inner().makers.len(), 1);
    assert_eq!(client.online_makers(filter("KAS", "BTC")).await.unwrap().into_inner().makers.len(), 1);
    assert!(client.online_makers(filter("BTC", "KAS")).await.unwrap().into_inner().makers.is_empty());

    // Metrics over the API: node counters, libp2p bandwidth and process memory.
    let m = client.metrics(pb::Empty {}).await.unwrap().into_inner().openmetrics;
    assert!(m.contains("market_discovery_published_total{result=\"ok\"} 1"), "{m}");
    assert!(m.contains("libp2p_bandwidth_bytes_total"), "{m}");
    assert!(m.lines().any(|l| l.starts_with("process_resident_memory_bytes ") && !l.ends_with(" 0")), "{m}");

    // The other node received it through the network.
    let mut on_b = false;
    for _ in 0..100 {
        if !handle_b.online_makers().await.unwrap().is_empty() {
            on_b = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(on_b);

    // Invalid input maps to InvalidArgument.
    let err = client.publish_signed(pb::PublishSignedRequest { envelope: vec![1, 2, 3] }).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // Clients are still connected (one follows Events): shutdown must still finish, after the
    // grace period.
    let _ = stop_tx.send(());
    tokio::time::timeout(p2p_market_discovery::SHUTDOWN_GRACE + Duration::from_secs(3), server)
        .await
        .expect("server did not stop")
        .unwrap()
        .unwrap();
    assert!(!socket.exists(), "socket not removed on shutdown");
    drop((events, client, bad));
    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
}
