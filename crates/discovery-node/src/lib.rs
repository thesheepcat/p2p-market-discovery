//! A peer-to-peer node that propagates signed "maker online" announcements over Tor or clearnet.
//!
//! The network carries no offers and no prices. A market maker announces that it is ONLINE
//! ([`MakerOnline`]: the swap directions it serves, such as KAS->BTC, and where takers reach it)
//! and that it went OFFLINE ([`MakerOffline`]); takers keep a live list of online makers and
//! negotiate with them directly. The node is a rust-libp2p application: GossipSub (one topic,
//! `makers-online/v1`) carries the signed announcements, Tor is reached through an external
//! SOCKS5 proxy, and validation plus the local list of online makers sit on top. A client embeds
//! the node:
//!
//! ```no_run
//! # async fn demo() -> Result<(), discovery_node::NodeError> {
//! use discovery_node::{Config, Node};
//! let config = Config::load(std::path::Path::new("node.toml"))?;
//! let (node, handle) = Node::start(config).await?;
//! let makers = handle.online_makers().await?;
//! let mut events = handle.events();
//! # let _ = (makers, events.recv().await);
//! node.shutdown().await?;
//! # Ok(()) }
//! ```

#![forbid(unsafe_code)]

pub mod behaviour;
pub mod clock;
pub mod config;
pub mod discovery;
pub mod error;
pub mod events;
pub mod gossip;
pub mod maker;
pub mod metrics;
pub mod mode;
pub mod node;
pub mod transport;

/// Generated protobuf types of `proto/makers.proto` (package `makers.v1`).
pub mod proto {
    #![allow(clippy::all, missing_docs)]
    include!(concat!(env!("OUT_DIR"), "/makers.v1.rs"));
}

pub use clock::{Clock, ManualClock, SystemClock};
pub use config::Config;
pub use error::{ConfigError, NodeError};
pub use events::{FilteredMakerEvent, MakerEvent, MeshInfo, NodeEvent, NodeStatus, PeerInfo, RemovalReason};
pub use maker::model::{
    Feature, KeyType, MakerId, MakerOffline, MakerOnline, StoredMaker, SwapDirection, TrustProof, validate_asset,
};
pub use maker::sign::MakerSigningKey;
pub use maker::spam::{NoSpamGuard, SpamGuard};
pub use mode::NetworkMode;
pub use node::{Node, NodeHandle, NodeOptions};

/// Re-export so clients can build addresses without depending on libp2p directly.
pub use libp2p::{Multiaddr, PeerId};
