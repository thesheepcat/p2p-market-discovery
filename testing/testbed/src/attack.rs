//! The adversary: a plain GossipSub peer (no validation) that joins the market topic and sends
//! invalid offers to its targets, then writes what happened to a JSON report.

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Args;
use futures::StreamExt;
use libp2p::gossipsub::{self, IdentTopic, MessageAuthenticity, ValidationMode};
use libp2p::multiaddr::Protocol;
use libp2p::swarm::SwarmEvent;
use libp2p::{Multiaddr, PeerId, SwarmBuilder, noise, tcp, yamux};
use offer_node::offer::model::{Envelope, Signed, envelope};
use prost::Message as _;
use serde_json::json;

use crate::makers::SimMaker;

#[derive(Debug, Clone, Args)]
pub struct AttackArgs {
    /// Honest node to attack: a full multiaddr with /p2p/<peer id>. Repeatable.
    #[arg(long = "target", required = true)]
    pub targets: Vec<Multiaddr>,
    #[arg(long, default_value_t = 60)]
    pub duration_s: u64,
    /// Invalid messages per second.
    #[arg(long, default_value_t = 5.0)]
    pub rate: f64,
    #[arg(long, default_value = "KAS-BTC")]
    pub market: String,
    /// Where to write the JSON report.
    #[arg(long)]
    pub report: PathBuf,
}

/// The rotating set of invalid messages; every call produces fresh bytes (new message ids).
struct BadMessages {
    maker: SimMaker,
    market: String,
    n: u64,
}

impl BadMessages {
    fn next(&mut self) -> (&'static str, Vec<u8>) {
        self.n += 1;
        match self.n % 4 {
            0 => {
                // Valid book with a corrupted signature.
                let mut env = Envelope::decode(self.maker.signed_book(&self.market, 180_000).as_slice()).unwrap();
                if let Some(envelope::Kind::Book(s)) = &mut env.kind {
                    s.signature[0] ^= 0xff;
                }
                ("bad_signature", env.encode_to_vec())
            }
            1 => {
                // Correctly signed book for another market, sent on this market's topic.
                ("wrong_market", self.maker.signed_book("FAKE-COIN", 180_000))
            }
            2 => {
                let garbage = Envelope {
                    kind: Some(envelope::Kind::Book(Signed {
                        body: rand::random::<[u8; 32]>().to_vec(),
                        signature: vec![7; 64],
                    })),
                };
                ("undecodable_body", garbage.encode_to_vec())
            }
            _ => ("random_bytes", [rand::random::<[u8; 32]>(), rand::random::<[u8; 32]>()].concat()),
        }
    }
}

pub async fn run(a: AttackArgs) -> Result<()> {
    let mut swarm: libp2p::Swarm<gossipsub::Behaviour> = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(tcp::Config::default(), noise::Config::new, yamux::Config::default)?
        .with_behaviour(|_| {
            let cfg = gossipsub::ConfigBuilder::default()
                .validation_mode(ValidationMode::Anonymous)
                .message_id_fn(|m: &gossipsub::Message| offer_node::gossip::message_id(&m.data))
                .heartbeat_interval(Duration::from_millis(500))
                .build()
                .expect("valid gossipsub config");
            gossipsub::Behaviour::new(MessageAuthenticity::Anonymous, cfg).expect("anonymous gossipsub")
        })?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    let me = *swarm.local_peer_id();
    let topic = IdentTopic::new(offer_node::offer::model::topic_for_market(&a.market));
    swarm.behaviour_mut().subscribe(&topic)?;

    let target_ids: Vec<(PeerId, Multiaddr)> = a
        .targets
        .iter()
        .map(|t| {
            let id = t.iter().find_map(|p| if let Protocol::P2p(id) = p { Some(id) } else { None });
            id.map(|id| (id, t.clone())).context("target must end with /p2p/<peer id>")
        })
        .collect::<Result<_>>()?;
    for (_, addr) in &target_ids {
        swarm.dial(addr.clone())?;
    }

    let mut bad = BadMessages { maker: SimMaker::new(7), market: a.market.clone(), n: 0 };
    let maker_hex = bad.maker.hex.clone();

    let start = Instant::now();
    let end = start + Duration::from_secs(a.duration_s);
    let mut send = tokio::time::interval(Duration::from_secs_f64(1.0 / a.rate.max(0.01)));
    let mut redial = tokio::time::interval(Duration::from_secs(5));
    redial.tick().await;

    let mut connected: HashSet<PeerId> = HashSet::new();
    let (mut established, mut closed, mut dial_errors, mut redials, mut sent_ok) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let mut sent_by_kind: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut publish_errors: BTreeMap<String, u64> = BTreeMap::new();
    let mut last_dial_error = String::new();
    let mut first_close_s: Option<f64> = None;

    while Instant::now() < end {
        tokio::select! {
            _ = tokio::time::sleep_until(end.into()) => break,
            _ = send.tick() => {
                let (kind, data) = bad.next();
                match swarm.behaviour_mut().publish(topic.clone(), data) {
                    Ok(_) => { sent_ok += 1; *sent_by_kind.entry(kind).or_default() += 1; }
                    Err(e) => *publish_errors.entry(format!("{e:?}")).or_default() += 1,
                }
            }
            _ = redial.tick() => {
                for (id, addr) in &target_ids {
                    if !connected.contains(id) {
                        redials += 1;
                        let _ = swarm.dial(addr.clone());
                    }
                }
            }
            ev = swarm.select_next_some() => match ev {
                SwarmEvent::ConnectionEstablished { peer_id, .. } => { established += 1; connected.insert(peer_id); }
                SwarmEvent::ConnectionClosed { peer_id, num_established, .. } => {
                    closed += 1;
                    first_close_s.get_or_insert(start.elapsed().as_secs_f64());
                    if num_established == 0 { connected.remove(&peer_id); }
                }
                SwarmEvent::OutgoingConnectionError { error, .. } => { dial_errors += 1; last_dial_error = error.to_string(); }
                _ => {}
            },
        }
    }

    let report = json!({
        "peer_id": me.to_string(),
        "maker_pubkey_hex": maker_hex,
        "duration_s": start.elapsed().as_secs_f64(),
        "sent_ok": sent_ok,
        "sent_by_kind": sent_by_kind,
        "publish_errors": publish_errors,
        "connections_established": established,
        "connections_closed": closed,
        "first_disconnect_s": first_close_s,
        "redials": redials,
        "dial_errors": dial_errors,
        "last_dial_error": last_dial_error,
        "connected_at_end": connected.iter().map(|p| p.to_string()).collect::<Vec<_>>(),
    });
    if let Some(dir) = a.report.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(&a.report, serde_json::to_string_pretty(&report)?)?;
    eprintln!("attack finished: {}", serde_json::to_string(&report)?);
    Ok(())
}
