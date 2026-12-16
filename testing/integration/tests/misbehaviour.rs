//! A raw GossipSub peer that does not validate sends invalid messages to a node: they are
//! rejected, never forwarded, and the sender's score drops until it is disconnected.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use discovery_node::maker::model::{Envelope, Signed, TOPIC, envelope};
use discovery_node::{KeyType, MakerSigningKey, SystemClock};
use futures::StreamExt;
use libp2p::gossipsub::{self, IdentTopic, MessageAuthenticity, ValidationMode};
use libp2p::swarm::SwarmEvent;
use libp2p::{Multiaddr, SwarmBuilder, noise, tcp, yamux};
use prost::Message as _;

fn bad_messages(now_ms: u64) -> Vec<Vec<u8>> {
    let key = MakerSigningKey::generate(KeyType::Ed25519);
    let good = key.sign_online(sample_online(now_ms, 1, 180_000));
    // Same envelope with a corrupted signature.
    let mut bad_sig = Envelope::decode(good.as_slice()).unwrap();
    if let Some(envelope::Kind::Online(s)) = &mut bad_sig.kind {
        s.signature[0] ^= 0xff;
    }
    // Validly signed, but announces no swap direction.
    let mut no_directions = sample_online(now_ms, 2, 180_000);
    no_directions.directions.clear();
    let bad_fields = key.sign_online(no_directions);
    // Undecodable body.
    let garbage_body = Envelope { kind: Some(envelope::Kind::Online(Signed { body: vec![0xff; 40], signature: vec![1; 64] })) };
    vec![bad_sig.encode_to_vec(), bad_fields, garbage_body.encode_to_vec(), vec![0xde, 0xad, 0xbe, 0xef]]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_messages_are_rejected_not_forwarded_and_penalized() {
    init_tracing();
    let a = start_clearnet(&[], Arc::new(SystemClock)).await;
    let b = start_clearnet(&[a.p2p_addr()], Arc::new(SystemClock)).await;
    assert!(wait_for_mesh(std::slice::from_ref(&b), 1, Duration::from_secs(20)).await);

    // The attacker: plain GossipSub, anonymous, no validation.
    let mut evil: libp2p::Swarm<gossipsub::Behaviour> = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(tcp::Config::default(), noise::Config::new, yamux::Config::default)
        .unwrap()
        .with_behaviour(|_| {
            let cfg = gossipsub::ConfigBuilder::default()
                .validation_mode(ValidationMode::Anonymous)
                .message_id_fn(|m: &gossipsub::Message| discovery_node::gossip::message_id(&m.data))
                .heartbeat_interval(Duration::from_millis(200))
                .build()
                .unwrap();
            gossipsub::Behaviour::new(MessageAuthenticity::Anonymous, cfg).unwrap()
        })
        .unwrap()
        .build();
    let evil_id = *evil.local_peer_id();
    let topic = IdentTopic::new(TOPIC);
    evil.behaviour_mut().subscribe(&topic).unwrap();
    evil.dial(a.addr.clone()).unwrap();

    // Wait until the node announces its subscription to the attacker.
    let subscribed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let SwarmEvent::Behaviour(gossipsub::Event::Subscribed { .. }) = evil.select_next_some().await {
                break;
            }
        }
    })
    .await;
    assert!(subscribed.is_ok(), "attacker never saw the node's subscription");

    let now = a.handle.now_ms();
    let messages = bad_messages(now);
    let sent = messages.len();
    for m in messages {
        evil.behaviour_mut().publish(topic.clone(), m).unwrap();
    }
    // Drive the attacker swarm in the background so its messages go out.
    let driver = tokio::spawn(async move {
        loop {
            let _ = evil.select_next_some().await;
        }
    });

    // The node rejects every message and the attacker's score falls; at the graylist threshold the
    // node disconnects and blocks it.
    let penalized = wait_for(Duration::from_secs(15), || async {
        let s = a.handle.status().await.unwrap();
        match s.peers.iter().find(|p| p.peer == evil_id) {
            Some(p) => p.score < discovery_node::gossip::GRAYLIST_THRESHOLD,
            None => true, // already disconnected and blocked
        }
    })
    .await;
    assert!(penalized, "attacker was not penalized");
    let metrics = a.handle.metrics().render();
    let rejected: f64 = metrics
        .lines()
        .filter(|l| l.starts_with("market_discovery_validation_total{") && l.contains("outcome=\"reject\""))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum();
    // Three rejected messages put the attacker below the graylist threshold (-10 x 3^2 = -90),
    // after which GossipSub drops its RPCs without validating them.
    assert!((3..=sent).contains(&(rejected as usize)), "{rejected} rejected of {sent}\n{metrics}");

    // Nothing reached the honest neighbour, and nothing was stored.
    let b_metrics = b.handle.metrics().render();
    assert!(!b_metrics.lines().any(|l| l.starts_with("market_discovery_validation_total{")), "{b_metrics}");
    assert!(a.handle.online_makers().await.unwrap().is_empty());
    assert!(b.handle.online_makers().await.unwrap().is_empty());

    // Once blocked, it cannot reconnect.
    let blocked =
        wait_for(Duration::from_secs(10), || async { !a.handle.status().await.unwrap().peers.iter().any(|p| p.peer == evil_id) })
            .await;
    assert!(blocked, "attacker still connected");
    driver.abort();

    let _: Multiaddr = a.addr.clone();
    a.stop().await;
    b.stop().await;
}
