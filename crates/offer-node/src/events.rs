//! Events and status reported to the client.

use libp2p::{Multiaddr, PeerId};

pub use crate::maker::store::{MakerEvent, RemovalReason};

/// Everything the node reports on its event channel.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)] // maker events dominate; boxing would only add allocations
pub enum NodeEvent {
    /// The list of online makers changed.
    Maker(MakerEvent),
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
        reason: String,
    },
}

/// The GossipSub mesh of the makers topic.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MeshInfo {
    pub mesh_peers: usize,
    /// Connected peers subscribed to the topic (mesh or not).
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
    /// Mesh of the makers topic (all zero on a bootstrap node, which joins no topic).
    pub mesh: MeshInfo,
    /// Makers currently in the local list.
    pub online_makers: usize,
    pub known_peers: usize,
    pub routing_table_peers: usize,
    pub peers: Vec<PeerInfo>,
}
