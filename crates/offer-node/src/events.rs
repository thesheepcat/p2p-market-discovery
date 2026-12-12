//! Events and status reported to the client.

use libp2p::{Multiaddr, PeerId};

pub use crate::offer::book::{OfferEvent, RemovalReason};

/// Everything the node reports on its event channel.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)] // offer events dominate; boxing would only add allocations
pub enum NodeEvent {
    /// The offer book changed.
    Offer(OfferEvent),
    PeerConnected {
        peer: PeerId,
        outbound: bool,
    },
    PeerDisconnected {
        peer: PeerId,
    },
    /// The node has fewer connections than `min_peers`.
    BelowMinPeers {
        connected: usize,
        min_peers: usize,
    },
    /// A local publish did not reach the network.
    PublishFailed {
        market: String,
        reason: String,
    },
}

/// A GossipSub mesh size for one market.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeshInfo {
    pub market: String,
    pub mesh_peers: usize,
    /// Connected peers subscribed to this market (mesh or not).
    pub topic_peers: usize,
}

/// A connected peer as seen by the node.
#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub peer: PeerId,
    pub outbound: bool,
    pub address: Multiaddr,
    pub score: f64,
}

/// Snapshot of the node state.
#[derive(Debug, Clone)]
pub struct NodeStatus {
    pub peer_id: PeerId,
    pub mode: crate::mode::NetworkMode,
    /// Running as a dedicated bootstrap node.
    pub bootstrap_node: bool,
    pub connected_peers: usize,
    pub outbound_peers: usize,
    pub listen_addresses: Vec<Multiaddr>,
    pub external_addresses: Vec<Multiaddr>,
    pub subscriptions: Vec<String>,
    pub mesh: Vec<MeshInfo>,
    pub book_entries: usize,
    pub book_per_market: Vec<(String, usize)>,
    pub known_peers: usize,
    pub routing_table_peers: usize,
    pub peers: Vec<PeerInfo>,
}
