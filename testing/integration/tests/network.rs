//! In-process multi-node tests over loopback TCP in clearnet mode.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use futures::FutureExt;
use offer_node::offer::validate::Step;
use offer_node::{
    Cancel, Clock, KeyType, MakerSigningKey, ManualClock, NodeError, NodeEvent, OfferEvent, RemovalReason, SystemClock,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offer_reaches_20_nodes_within_2_seconds() {
    init_tracing();
    let nodes = start_network(20, &[MARKET], Arc::new(SystemClock)).await;
    assert!(wait_for_mesh(&nodes, MARKET, 2, Duration::from_secs(30)).await, "meshes did not form");

    let key = MakerSigningKey::generate(KeyType::Secp256k1Schnorr);
    let maker = key.maker_id().pubkey_hex();
    let publisher = &nodes[7].handle;
    let started = Instant::now();
    publisher.publish_book(sample_book(MARKET, publisher.now_ms(), 1, 180_000), &key).await.unwrap();
    let all = wait_for(Duration::from_secs(2), || holders(&nodes, MARKET, &maker, 1).then(|n| async move { n == 20 })).await;
    let elapsed = started.elapsed();
    let reached = holders(&nodes, MARKET, &maker, 1).await;
    assert!(all, "only {reached}/20 nodes hold the offer after {elapsed:?}");
    eprintln!("offer reached 20 nodes in {elapsed:?}");

    // A refresh with a new price replaces the old book everywhere.
    let mut refreshed = sample_book(MARKET, publisher.now_ms(), 2, 180_000);
    refreshed.sides[0].levels[0].price = 105;
    nodes[3].handle.publish_book(refreshed, &key).await.unwrap();
    assert!(wait_for(Duration::from_secs(2), || holders(&nodes, MARKET, &maker, 2).then(|n| async move { n == 20 })).await);
    for t in &nodes {
        let books = t.handle.offers(MARKET).await.unwrap();
        assert_eq!(books.len(), 1);
        assert_eq!(books[0].side("sat2kas").unwrap().levels[0].price, 105);
        assert_eq!(books[0].to_satkas_payload()["sat2kas"][0]["price"], 105);
    }

    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unrefreshed_offer_expires_everywhere() {
    init_tracing();
    let clock = ManualClock::starting_now();
    let nodes = start_network(10, &[MARKET], Arc::new(clock.clone())).await;
    assert!(wait_for_mesh(&nodes, MARKET, 1, Duration::from_secs(30)).await);

    let key = MakerSigningKey::generate(KeyType::Ed25519);
    let maker = key.maker_id().pubkey_hex();
    nodes[0].handle.publish_book(sample_book(MARKET, clock.now_ms(), 1, 20_000), &key).await.unwrap();
    assert!(wait_for(Duration::from_secs(3), || holders(&nodes, MARKET, &maker, 1).then(|n| async move { n == 10 })).await);

    let mut events = nodes[5].handle.events();
    clock.advance_ms(20_000);
    let gone = wait_for(Duration::from_secs(5), || holders(&nodes, MARKET, &maker, 1).then(|n| async move { n == 0 })).await;
    assert!(gone, "offer still present after its expiry");
    let saw_expired = loop {
        match events.try_recv() {
            Ok(NodeEvent::Offer(OfferEvent::Removed { reason: RemovalReason::Expired, .. })) => break true,
            Ok(_) => continue,
            Err(_) => break false,
        }
    };
    assert!(saw_expired);
    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_removes_offer_and_replay_is_refused() {
    init_tracing();
    let nodes = start_network(10, &[MARKET], Arc::new(SystemClock)).await;
    assert!(wait_for_mesh(&nodes, MARKET, 1, Duration::from_secs(30)).await);

    let key = MakerSigningKey::generate(KeyType::Secp256k1Schnorr);
    let maker = key.maker_id().pubkey_hex();
    let h = &nodes[2].handle;
    let original = key.sign_book(sample_book(MARKET, h.now_ms(), 10, 180_000));
    h.publish_signed(original.clone()).await.unwrap();
    assert!(wait_for(Duration::from_secs(3), || holders(&nodes, MARKET, &maker, 10).then(|n| async move { n == 10 })).await);

    let cancel = Cancel { version: 1, market: MARKET.into(), created_at_ms: h.now_ms(), sequence: 11, ..Default::default() };
    h.cancel_book(cancel, &key).await.unwrap();
    let gone = wait_for(Duration::from_secs(3), || async {
        for t in &nodes {
            if !t.handle.offers(MARKET).await.unwrap().is_empty() {
                return false;
            }
        }
        true
    })
    .await;
    assert!(gone, "cancelled offer still present");

    // Replaying the old signed book is refused (stale sequence) and not re-added anywhere.
    let err = nodes[8].handle.publish_signed(original).await.unwrap_err();
    assert!(matches!(err, NodeError::Validation(ref e) if e.step == Step::Sequence), "{err}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(holders(&nodes, MARKET, &maker, 10).await, 0);
    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maker_over_rate_limit_is_refused_others_unaffected() {
    init_tracing();
    let nodes = start_network(3, &[MARKET], Arc::new(SystemClock)).await;
    assert!(wait_for_mesh(&nodes, MARKET, 1, Duration::from_secs(30)).await);
    let h = &nodes[0].handle;
    let key = MakerSigningKey::generate(KeyType::Ed25519);
    for seq in 1..=3 {
        h.publish_book(sample_book(MARKET, h.now_ms(), seq, 180_000), &key).await.unwrap();
    }
    let err = h.publish_book(sample_book(MARKET, h.now_ms(), 4, 180_000), &key).await.unwrap_err();
    assert!(matches!(err, NodeError::Validation(ref e) if e.step == Step::RateLimit), "{err}");
    let other = MakerSigningKey::generate(KeyType::Ed25519);
    h.publish_book(sample_book(MARKET, h.now_ms(), 1, 180_000), &other).await.unwrap();
    let maker = key.maker_id().pubkey_hex();
    assert!(wait_for(Duration::from_secs(3), || holders(&nodes, MARKET, &maker, 3).then(|n| async move { n == 3 })).await);
    for n in nodes {
        n.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_discover_each_other_from_one_bootstrap_node() {
    init_tracing();
    let first = start_clearnet(&[], &[MARKET], Arc::new(SystemClock)).await;
    let boot = vec![first.p2p_addr()];
    let mut nodes = vec![first];
    for _ in 0..7 {
        nodes.push(start_clearnet(&boot, &[MARKET], Arc::new(SystemClock)).await);
    }
    // min_peers is 4 in the test configuration; peers beyond the bootstrap node must come from
    // Kademlia / Identify.
    let ok = wait_for(Duration::from_secs(40), || async {
        for n in &nodes[1..] {
            let s = n.handle.status().await.unwrap();
            if s.connected_peers < 4 {
                return false;
            }
        }
        true
    })
    .await;
    for n in &nodes {
        let s = n.handle.status().await.unwrap();
        eprintln!("{}: connected {} outbound {} table {}", s.peer_id, s.connected_peers, s.outbound_peers, s.routing_table_peers);
    }
    assert!(ok, "nodes did not reach min_peers through discovery");
    // Peers that were dialed successfully are remembered in peers.json on shutdown.
    let dir = nodes[3].dir.path().to_path_buf();
    for n in nodes.drain(..) {
        if n.dir.path() == dir {
            let TestNode { node, dir: keep, .. } = n;
            node.unwrap().shutdown().await.unwrap();
            let peers = std::fs::read_to_string(keep.path().join("peers.json")).unwrap();
            assert!(peers.contains("/ip4/127.0.0.1/tcp/"), "{peers}");
        } else {
            n.stop().await;
        }
    }
}
