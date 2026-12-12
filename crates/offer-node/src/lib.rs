//! A peer-to-peer node that propagates signed market-maker offer books over Tor or clearnet.
//!
//! The node is a rust-libp2p application: GossipSub (one topic per market) carries signed
//! [`MakerBook`](offer::model::MakerBook)s, Tor is reached through an external SOCKS5 proxy, and
//! validation plus the local offer book sit on top. A client embeds the node:
//!
//! ```no_run
//! # async fn demo() -> Result<(), offer_node::NodeError> {
//! use offer_node::{Config, Node};
//! let config = Config::load(std::path::Path::new("node.toml"))?;
//! let (node, handle) = Node::start(config).await?;
//! handle.subscribe("KAS-BTC").await?;
//! let books = handle.offers("KAS-BTC").await?;
//! let mut events = handle.events();
//! # let _ = (books, events.recv().await);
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
pub mod metrics;
pub mod mode;
pub mod node;
pub mod offer;
pub mod transport;

/// Generated protobuf types of `proto/offer.proto` (package `offers.v1`).
pub mod proto {
    #![allow(clippy::all, missing_docs)]
    include!(concat!(env!("OUT_DIR"), "/offers.v1.rs"));
}

pub use clock::{Clock, ManualClock, SystemClock};
pub use config::Config;
pub use error::{ConfigError, NodeError};
pub use events::{MeshInfo, NodeEvent, NodeStatus, OfferEvent, PeerInfo, RemovalReason};
pub use mode::NetworkMode;
pub use node::{Node, NodeHandle, NodeOptions};
pub use offer::model::{BookKey, Cancel, KeyType, MakerBook, MakerId, PriceLevel, SideBook, StoredBook};
pub use offer::sign::MakerSigningKey;
pub use offer::spam::{NoSpamGuard, SpamGuard};

/// Re-export so clients can build addresses without depending on libp2p directly.
pub use libp2p::{Multiaddr, PeerId};
