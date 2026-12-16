//! The composed `NetworkBehaviour` of the node.

// The derive generates match arms for behaviours whose events are `Infallible`.
#![allow(unreachable_code)]

pub mod mode_guard;

use std::time::Duration;

use libp2p::swarm::NetworkBehaviour;
use libp2p::{StreamProtocol, allow_block_list, connection_limits, gossipsub, identify, identity::Keypair, kad, ping};

use crate::config::Config;
use crate::error::NodeError;
use crate::mode::NetworkMode;

pub use mode_guard::ModeGuard;

/// Private Kademlia protocol, so the DHT never mixes with the public IPFS DHT.
pub const KAD_PROTOCOL: StreamProtocol = StreamProtocol::new("/p2p-market-discovery/kad/1.0.0");
/// Identify protocol version string.
pub const IDENTIFY_PROTOCOL: &str = "/p2p-market-discovery/id/1.0.0";

/// Order matters: the guard, block list and limits deny connections before other behaviours
/// allocate state for them.
#[derive(NetworkBehaviour)]
pub struct NodeBehaviour {
    pub mode_guard: ModeGuard,
    pub blocked: allow_block_list::Behaviour<allow_block_list::BlockedPeers>,
    pub limits: connection_limits::Behaviour,
    pub gossipsub: gossipsub::Behaviour,
    pub kad: kad::Behaviour<kad::store::MemoryStore>,
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
}

/// Connections accepted above the configured caps, evicted again by the connection manager.
pub const EVICTION_HEADROOM: u32 = 10;
/// Appended to the Identify agent version by a dedicated bootstrap node, so other nodes know it
/// will hang up soon and do not count it as a peer.
pub const BOOTSTRAP_AGENT_SUFFIX: &str = "+bootstrap";
/// Outbound connections a bootstrap node may hold besides its incoming sessions (Kademlia).
const BOOTSTRAP_OUTBOUND_ROOM: u32 = 32;

/// The connection caps in effect: `(max_established, max_established_incoming, max_pending_incoming)`.
/// A bootstrap node holds many short sessions instead of a few long connections.
pub fn connection_caps(config: &Config) -> (u32, u32, u32) {
    let c = &config.connections;
    if config.bootstrap_node {
        let s = config.bootstrap.max_sessions;
        (s + BOOTSTRAP_OUTBOUND_ROOM, s, c.max_pending_incoming.max(64))
    } else {
        (c.max_established, c.max_established_incoming, c.max_pending_incoming)
    }
}

pub fn build(key: &Keypair, config: &Config) -> Result<NodeBehaviour, NodeError> {
    let mode = config.network_mode;
    let peer_id = key.public().to_peer_id();
    let c = &config.connections;

    // The configured caps are enforced by the node's connection manager, which evicts down to
    // half of them; the hard limits sit EVICTION_HEADROOM above so that a joining node is
    // admitted (and someone else evicted) instead of refused when a node is at its cap.
    let (max_established, max_incoming, max_pending_incoming) = connection_caps(config);
    let limits = connection_limits::ConnectionLimits::default()
        .with_max_established(Some(max_established + EVICTION_HEADROOM))
        .with_max_established_incoming(Some(max_incoming + EVICTION_HEADROOM))
        .with_max_established_per_peer(Some(1))
        .with_max_pending_incoming(Some(max_pending_incoming))
        .with_max_pending_outgoing(Some(c.max_pending_outgoing));

    let gossipsub = crate::gossip::build(mode).map_err(NodeError::Transport)?;

    let mut kad_config = kad::Config::new(KAD_PROTOCOL);
    kad_config.set_periodic_bootstrap_interval(Some(Duration::from_secs(300)));
    kad_config.set_query_timeout(match mode {
        NetworkMode::Tor => Duration::from_secs(120),
        NetworkMode::Clearnet => Duration::from_secs(30),
    });
    let mut kad = kad::Behaviour::with_config(peer_id, kad::store::MemoryStore::new(peer_id), kad_config);
    kad.set_mode(Some(kad::Mode::Server));

    // Only explicitly confirmed external addresses are advertised (hide_listen_addrs), and peer
    // addresses are not cached by identify (cache_size 0), so every address the node dials comes
    // from a source that filtered it.
    let identify = identify::Behaviour::new(
        identify::Config::new(IDENTIFY_PROTOCOL.to_string(), key.public())
            .with_agent_version(format!(
                "discovery-node/{}{}",
                env!("CARGO_PKG_VERSION"),
                if config.bootstrap_node { BOOTSTRAP_AGENT_SUFFIX } else { "" }
            ))
            .with_hide_listen_addrs(true)
            .with_cache_size(0)
            .with_interval(Duration::from_secs(300)),
    );

    let (interval, timeout) = match mode {
        NetworkMode::Tor => (Duration::from_secs(30), Duration::from_secs(40)),
        NetworkMode::Clearnet => (Duration::from_secs(15), Duration::from_secs(20)),
    };
    let ping = ping::Behaviour::new(ping::Config::new().with_interval(interval).with_timeout(timeout));

    Ok(NodeBehaviour {
        mode_guard: ModeGuard::new(mode).with_dial_limit(max_established as usize * 3 / 4),
        blocked: allow_block_list::Behaviour::default(),
        limits: connection_limits::Behaviour::new(limits),
        gossipsub,
        kad,
        identify,
        ping,
    })
}
