//! `Node` and `NodeHandle`: a single tokio task owns the libp2p `Swarm`; the client talks to it
//! only through commands (mpsc) and events (broadcast).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use libp2p::core::ConnectedPoint;
use libp2p::gossipsub::{self, MessageAcceptance, PublishError};
use libp2p::identity::Keypair;
use libp2p::metrics::Recorder;
use libp2p::swarm::dial_opts::DialOpts;
use libp2p::swarm::{ListenError, SwarmEvent};
use libp2p::{Multiaddr, PeerId, Swarm, SwarmBuilder, identify, kad};
use rand::Rng;
use rand::seq::SliceRandom;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval, timeout};

use crate::behaviour::{self, IDENTIFY_PROTOCOL, KAD_PROTOCOL, NodeBehaviour, NodeBehaviourEvent};
use crate::clock::{Clock, SystemClock};
use crate::config::{Config, Resolved};
use crate::discovery::{Backoff, KnownPeers};
use crate::error::NodeError;
use crate::events::{MeshInfo, NodeEvent, NodeStatus, OfferEvent, PeerInfo, RemovalReason};
use crate::gossip::{self, GRAYLIST_THRESHOLD};
use crate::metrics::{self, NodeMetrics};
use crate::mode::{NetworkMode, address_allowed, peer_id_of, with_peer_id, without_peer_id};
use crate::offer::book::OfferBook;
use crate::offer::model::{Cancel, MakerBook, StoredBook, ValidMessage, market_of_topic, validate_market};
use crate::offer::sign::MakerSigningKey;
use crate::offer::spam::{NoSpamGuard, SpamGuard};
use crate::offer::validate::{Outcome, Validator, ValidatorConfig, peek_market};

const EVENT_CHANNEL_CAPACITY: usize = 4096;
const COMMAND_CHANNEL_CAPACITY: usize = 256;
const BLOCK_DURATION: Duration = Duration::from_secs(3600);
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(5);
const EXPIRY_INTERVAL: Duration = Duration::from_millis(500);
const HOUSEKEEPING_INTERVAL: Duration = Duration::from_secs(60);
const RANDOM_WALK_INTERVAL: Duration = Duration::from_secs(600);
const DIAL_BACKOFF_MIN: Duration = Duration::from_secs(5);
const DIAL_BACKOFF_MAX: Duration = Duration::from_secs(300);
const MAX_DIAL_FAILURES: u32 = 3;
/// Connections younger than this are not trimmed: a joining node needs time for its Kademlia
/// bootstrap through the peer it reached first.
const TRIM_GRACE: Duration = Duration::from_secs(15);
/// After a bootstrap node hangs up, it is not dialed again for this long.
const SEED_COOLDOWN: Duration = Duration::from_secs(30);
/// Random-walk period of a bootstrap node, which keeps its routing table fresh this way since it
/// holds no lasting connections.
const BOOTSTRAP_WALK_INTERVAL: Duration = Duration::from_secs(60);
/// How often a bootstrap node checks its sessions for expiry.
const SESSION_TICK: Duration = Duration::from_secs(1);
/// An outbound peer must have been connected this long before rotation may replace it.
const ROTATION_MIN_AGE: Duration = Duration::from_secs(600);
/// How long the replacement dial of a rotation may take before the rotation is abandoned.
const ROTATION_DIAL_TIMEOUT: Duration = Duration::from_secs(120);
/// Retry delay when a rotation found no candidate or replacement.
const ROTATION_RETRY: Duration = Duration::from_secs(60);
/// The shorter grace used when a cap is (nearly) reached, so a full node frees slots quickly.
const TRIM_GRACE_FULL: Duration = Duration::from_secs(5);

/// Extension points for embedding and testing.
pub struct NodeOptions {
    pub clock: Arc<dyn Clock>,
    pub spam_guard: Arc<dyn SpamGuard>,
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self { clock: Arc::new(SystemClock), spam_guard: Arc::new(NoSpamGuard) }
    }
}

enum Command {
    Subscribe(String, oneshot::Sender<Result<(), NodeError>>),
    Unsubscribe(String, oneshot::Sender<Result<(), NodeError>>),
    Publish(Vec<u8>, oneshot::Sender<Result<(), NodeError>>),
    Offers(String, oneshot::Sender<Vec<StoredBook>>),
    Status(oneshot::Sender<NodeStatus>),
    Dial(Multiaddr, oneshot::Sender<Result<(), NodeError>>),
    Shutdown(oneshot::Sender<()>),
}

/// Owns the swarm task.
pub struct Node {
    task: JoinHandle<()>,
    cmd_tx: mpsc::Sender<Command>,
    metrics_task: Option<JoinHandle<()>>,
}

/// Cheap to clone; used by the client to drive the node.
#[derive(Clone)]
pub struct NodeHandle {
    cmd_tx: mpsc::Sender<Command>,
    events_tx: broadcast::Sender<NodeEvent>,
    peer_id: PeerId,
    contact: Arc<Vec<Multiaddr>>,
    clock: Arc<dyn Clock>,
    metrics: NodeMetrics,
}

impl Node {
    pub async fn start(config: Config) -> Result<(Node, NodeHandle), NodeError> {
        Self::start_with(config, NodeOptions::default()).await
    }

    pub async fn start_with(config: Config, options: NodeOptions) -> Result<(Node, NodeHandle), NodeError> {
        let resolved = config.resolve()?;
        prepare_data_dir(&resolved.data_dir)?;
        let key = load_or_create_key(&resolved.data_dir.join("node.key"))?;
        let peer_id = key.public().to_peer_id();

        if let Some(proxy) = resolved.socks_proxy {
            match timeout(Duration::from_secs(5), tokio::net::TcpStream::connect(proxy)).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => return Err(NodeError::SocksUnreachable { addr: proxy.to_string(), reason: e.to_string() }),
                Err(_) => return Err(NodeError::SocksUnreachable { addr: proxy.to_string(), reason: "timed out".into() }),
            }
        }

        let (metrics, swarm) = NodeMetrics::new_with(|registry| build_swarm(key, &config, &resolved, registry));
        let mut swarm = swarm?;
        start_listeners(&mut swarm, &resolved).await?;
        for addr in &resolved.external {
            swarm.add_external_address(addr.clone());
        }
        let contact: Vec<Multiaddr> = resolved.external.iter().map(|a| with_peer_id(a, peer_id)).collect();

        let validator = Validator::new(ValidatorConfig::from_offers(resolved.mode, &config.offers), options.spam_guard);
        let book = OfferBook::new(config.offers.max_book_entries, config.offers.max_ttl_secs * 1000)
            .with_policy(config.offers.full_book_policy);
        let known = KnownPeers::load(&resolved.data_dir.join("peers.json"), resolved.mode);
        let bootstrap: Vec<(PeerId, Multiaddr)> = resolved
            .bootstrap
            .iter()
            .filter_map(|a| Some((peer_id_of(a)?, without_peer_id(a))))
            .filter(|(p, _)| *p != peer_id)
            .collect();
        if bootstrap.is_empty() && known.is_empty() {
            tracing::warn!("no bootstrap peers and no known peers: the node will only accept inbound connections");
        }

        let (events_tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);

        let metrics_task = match resolved.metrics_listen {
            Some(addr) => Some(
                metrics::serve(addr, metrics.clone())
                    .await
                    .map_err(|e| NodeError::Listen { addr: addr.to_string(), reason: e.to_string() })?,
            ),
            None => None,
        };

        let mut runtime = Runtime {
            swarm,
            config: config.clone(),
            resolved,
            clock: options.clock.clone(),
            validator,
            book,
            events: events_tx.clone(),
            metrics: metrics.clone(),
            known,
            bootstrap,
            connections: HashMap::new(),
            dialing: HashSet::new(),
            dial_backoff: HashMap::new(),
            dial_failures: HashMap::new(),
            blocked_until: HashMap::new(),
            subscriptions: BTreeSet::new(),
            below_min_reported: false,
            next_rotation: if config.bootstrap_node {
                None
            } else {
                config.rotation_interval().map(|i| Instant::now() + jittered(i))
            },
            rotation: None,
            seeds: HashSet::new(),
            seed_cooldown: HashMap::new(),
        };
        for market in config.markets.subscribe.clone() {
            runtime.subscribe(&market)?;
        }
        runtime.start_discovery();

        tracing::info!(%peer_id, mode = %runtime.resolved.mode, "node started");
        let task = tokio::spawn(runtime.run(cmd_rx));
        let handle =
            NodeHandle { cmd_tx: cmd_tx.clone(), events_tx, peer_id, contact: Arc::new(contact), clock: options.clock, metrics };
        Ok((Node { task, cmd_tx, metrics_task }, handle))
    }

    /// Stops the swarm task, saving the known-peers file.
    pub async fn shutdown(self) -> Result<(), NodeError> {
        let (tx, rx) = oneshot::channel();
        if self.cmd_tx.send(Command::Shutdown(tx)).await.is_ok() {
            let _ = rx.await;
        }
        if let Some(t) = self.metrics_task {
            t.abort();
        }
        self.task.await.map_err(|_| NodeError::Shutdown)
    }
}

impl NodeHandle {
    async fn request<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Command) -> Result<T, NodeError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx.send(make(tx)).await.map_err(|_| NodeError::Shutdown)?;
        rx.await.map_err(|_| NodeError::Shutdown)
    }

    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Joins a market topic.
    pub async fn subscribe(&self, market: &str) -> Result<(), NodeError> {
        self.request(|tx| Command::Subscribe(market.to_string(), tx)).await?
    }

    pub async fn unsubscribe(&self, market: &str) -> Result<(), NodeError> {
        self.request(|tx| Command::Unsubscribe(market.to_string(), tx)).await?
    }

    /// Validates a signed envelope locally, stores it and publishes it on its market topic.
    pub async fn publish_signed(&self, envelope: Vec<u8>) -> Result<(), NodeError> {
        self.request(|tx| Command::Publish(envelope, tx)).await?
    }

    /// Signs `book` with `key` (used once, not retained) and publishes it. The maker fields of
    /// `book` are filled from the key.
    pub async fn publish_book(&self, book: MakerBook, key: &MakerSigningKey) -> Result<(), NodeError> {
        self.publish_signed(key.sign_book(book)).await
    }

    /// Signs `cancel` with `key` (used once, not retained) and publishes it.
    pub async fn cancel_book(&self, cancel: Cancel, key: &MakerSigningKey) -> Result<(), NodeError> {
        self.publish_signed(key.sign_cancel(cancel)).await
    }

    /// Current books of one market.
    pub async fn offers(&self, market: &str) -> Result<Vec<StoredBook>, NodeError> {
        self.request(|tx| Command::Offers(market.to_string(), tx)).await
    }

    pub fn events(&self) -> broadcast::Receiver<NodeEvent> {
        self.events_tx.subscribe()
    }

    pub async fn status(&self) -> Result<NodeStatus, NodeError> {
        self.request(Command::Status).await
    }

    /// The node's own advertised addresses with `/p2p/<peer id>`, for a book's `contact` field.
    pub fn contact_addresses(&self) -> Vec<Multiaddr> {
        self.contact.as_ref().clone()
    }

    /// Dials a peer explicitly (manual peering). The address must be allowed in the node's mode.
    pub async fn dial(&self, addr: Multiaddr) -> Result<(), NodeError> {
        self.request(|tx| Command::Dial(addr, tx)).await?
    }

    /// The clock the node validates against.
    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    pub fn metrics(&self) -> &NodeMetrics {
        &self.metrics
    }
}

#[derive(Debug, Clone)]
struct ConnInfo {
    outbound: bool,
    addr: Multiaddr,
    since: Instant,
}

struct Runtime {
    swarm: Swarm<NodeBehaviour>,
    config: Config,
    resolved: Resolved,
    clock: Arc<dyn Clock>,
    validator: Validator,
    book: OfferBook,
    events: broadcast::Sender<NodeEvent>,
    metrics: NodeMetrics,
    known: KnownPeers,
    bootstrap: Vec<(PeerId, Multiaddr)>,
    connections: HashMap<PeerId, ConnInfo>,
    dialing: HashSet<PeerId>,
    dial_backoff: HashMap<PeerId, Backoff>,
    dial_failures: HashMap<PeerId, u32>,
    blocked_until: HashMap<PeerId, Instant>,
    subscriptions: BTreeSet<String>,
    below_min_reported: bool,
    /// When the next outbound rotation is due (`None`: rotation off).
    next_rotation: Option<Instant>,
    rotation: Option<Rotation>,
    /// Peers that identified as dedicated bootstrap nodes: they hang up soon, so they are not
    /// counted as peers, not rotated to, and get a cooldown after each session.
    seeds: HashSet<PeerId>,
    seed_cooldown: HashMap<PeerId, Instant>,
}

/// An outbound rotation in progress: `replacement` is being dialed; once it is connected,
/// `victim` is disconnected.
struct Rotation {
    victim: PeerId,
    replacement: PeerId,
    started: Instant,
}

impl Runtime {
    async fn run(mut self, mut cmd_rx: mpsc::Receiver<Command>) {
        let mut expiry = interval(EXPIRY_INTERVAL);
        let mut maintenance = interval(MAINTENANCE_INTERVAL);
        let mut housekeeping = interval(HOUSEKEEPING_INTERVAL);
        let bootstrap_node = self.resolved.bootstrap_node;
        let mut walk = interval(if bootstrap_node { BOOTSTRAP_WALK_INTERVAL } else { RANDOM_WALK_INTERVAL });
        let mut sessions = interval(SESSION_TICK);
        for t in [&mut expiry, &mut maintenance, &mut housekeeping, &mut walk, &mut sessions] {
            t.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        walk.reset();
        loop {
            tokio::select! {
                event = self.swarm.select_next_some() => self.on_swarm_event(event),
                cmd = cmd_rx.recv() => match cmd {
                    Some(Command::Shutdown(reply)) => {
                        self.save_known_peers();
                        let _ = reply.send(());
                        break;
                    }
                    Some(cmd) => self.on_command(cmd),
                    None => {
                        self.save_known_peers();
                        break;
                    }
                },
                _ = expiry.tick() => self.expire(),
                _ = sessions.tick(), if bootstrap_node => self.expire_sessions(),
                _ = maintenance.tick() => self.maintain_connections(),
                _ = housekeeping.tick() => {
                    self.validator.housekeeping();
                    self.save_known_peers();
                }
                _ = walk.tick() => {
                    self.swarm.behaviour_mut().kad.get_closest_peers(PeerId::random());
                }
            }
        }
        tracing::info!("node stopped");
    }

    fn emit(&self, event: NodeEvent) {
        let _ = self.events.send(event);
    }

    fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    // ---- commands ----------------------------------------------------------------------------

    fn on_command(&mut self, cmd: Command) {
        match cmd {
            Command::Subscribe(market, reply) => {
                let _ = reply.send(self.subscribe(&market));
            }
            Command::Unsubscribe(market, reply) => {
                let r = validate_market(&market).map_err(|e| NodeError::InvalidMarket(e.to_string())).map(|_| {
                    self.swarm.behaviour_mut().gossipsub.unsubscribe(&gossip::topic(&market));
                    self.subscriptions.remove(&market);
                });
                let _ = reply.send(r);
            }
            Command::Publish(envelope, reply) => {
                let _ = reply.send(self.publish(envelope));
            }
            Command::Offers(market, reply) => {
                let _ = reply.send(self.book.market(&market));
            }
            Command::Status(reply) => {
                let _ = reply.send(self.status());
            }
            Command::Dial(addr, reply) => {
                let r = if address_allowed(self.resolved.mode, &addr) {
                    self.swarm.dial(addr).map_err(|e| NodeError::Transport(e.to_string()))
                } else {
                    Err(NodeError::Transport(format!("address {addr} is not allowed in {} mode", self.resolved.mode)))
                };
                let _ = reply.send(r);
            }
            Command::Shutdown(_) => unreachable!("handled in run()"),
        }
    }

    fn subscribe(&mut self, market: &str) -> Result<(), NodeError> {
        if self.resolved.bootstrap_node {
            return Err(NodeError::Config(crate::error::ConfigError::Invalid {
                field: "bootstrap_node".into(),
                reason: "a bootstrap node joins no market".into(),
            }));
        }
        validate_market(market).map_err(|e| NodeError::InvalidMarket(e.to_string()))?;
        let topic = gossip::topic(market);
        let gs = &mut self.swarm.behaviour_mut().gossipsub;
        gs.subscribe(&topic).map_err(|e| NodeError::InvalidMarket(format!("{market}: {e:?}")))?;
        let _ = gs.set_topic_params(topic, gossip::topic_score_params());
        self.subscriptions.insert(market.to_string());
        Ok(())
    }

    fn publish(&mut self, envelope: Vec<u8>) -> Result<(), NodeError> {
        let now = self.now_ms();
        let market = peek_market(&envelope).map_err(NodeError::Validation)?;
        let valid = match self.validator.validate(&market, &envelope, &self.book, now) {
            Ok(v) => v,
            Err(e) => {
                self.metrics.published("invalid");
                return Err(NodeError::Validation(e));
            }
        };
        self.apply(valid, now);
        match self.swarm.behaviour_mut().gossipsub.publish(gossip::topic(&market), envelope) {
            Ok(_) | Err(PublishError::Duplicate) => {
                self.metrics.published("ok");
                Ok(())
            }
            Err(PublishError::NoPeersSubscribedToTopic) | Err(PublishError::AllQueuesFull(_)) => {
                self.metrics.published("insufficient_peers");
                self.emit(NodeEvent::PublishFailed {
                    market: market.clone(),
                    reason: "no peers subscribed to the market".into(),
                });
                Err(NodeError::InsufficientPeers(market))
            }
            Err(e) => {
                self.metrics.published("error");
                self.emit(NodeEvent::PublishFailed { market, reason: e.to_string() });
                Err(NodeError::Publish(e.to_string()))
            }
        }
    }

    fn status(&mut self) -> NodeStatus {
        let gs = &self.swarm.behaviour().gossipsub;
        let mesh = self
            .subscriptions
            .iter()
            .map(|m| {
                let hash = gossip::topic(m).hash();
                MeshInfo {
                    market: m.clone(),
                    mesh_peers: gs.mesh_peers(&hash).count(),
                    topic_peers: gs.all_peers().filter(|(_, topics)| topics.contains(&&hash)).count(),
                }
            })
            .collect();
        let peers = self
            .connections
            .iter()
            .map(|(p, c)| PeerInfo {
                peer: *p,
                outbound: c.outbound,
                address: c.addr.clone(),
                score: gs.peer_score(p).unwrap_or(0.0),
            })
            .collect();
        let routing_table_peers = self.swarm.behaviour_mut().kad.kbuckets().map(|b| b.num_entries()).sum();
        NodeStatus {
            peer_id: *self.swarm.local_peer_id(),
            mode: self.resolved.mode,
            bootstrap_node: self.resolved.bootstrap_node,
            connected_peers: self.connections.len(),
            outbound_peers: self.connections.values().filter(|c| c.outbound).count(),
            listen_addresses: self.swarm.listeners().cloned().collect(),
            external_addresses: self.swarm.external_addresses().cloned().collect(),
            subscriptions: self.subscriptions.iter().cloned().collect(),
            mesh,
            book_entries: self.book.len(),
            book_per_market: self.book.market_sizes(),
            known_peers: self.known.len(),
            routing_table_peers,
            peers,
        }
    }

    // ---- offers ------------------------------------------------------------------------------

    fn on_gossip_message(&mut self, source: PeerId, id: gossipsub::MessageId, message: gossipsub::Message) {
        let now = self.now_ms();
        let result = match market_of_topic(message.topic.as_str()) {
            Some(market) => self.validator.validate(market, &message.data, &self.book, now),
            None => Err(crate::offer::validate::ValidationError {
                step: crate::offer::validate::Step::Market,
                reason: format!("unknown topic {}", message.topic),
            }),
        };
        let gs = &mut self.swarm.behaviour_mut().gossipsub;
        match result {
            Ok(valid) => {
                gs.report_message_validation_result(&id, &source, MessageAcceptance::Accept);
                self.metrics.validation("accept", "ok");
                self.apply(valid, now);
            }
            Err(e) => {
                let (acceptance, label) = match e.outcome() {
                    Outcome::Ignore => (MessageAcceptance::Ignore, "ignore"),
                    _ => (MessageAcceptance::Reject, "reject"),
                };
                gs.report_message_validation_result(&id, &source, acceptance);
                self.metrics.validation(label, e.step.name());
                tracing::debug!(peer = %source, error = %e, "message not accepted");
            }
        }
    }

    fn apply(&mut self, valid: ValidMessage, now: u64) {
        let events = self.book.apply(valid, now);
        if events.is_empty() {
            return;
        }
        self.metrics.set_book_entries(self.book.len());
        for event in events {
            self.metrics.book_event(match &event {
                OfferEvent::Added(_) => "added",
                OfferEvent::Updated(_) => "updated",
                OfferEvent::Removed { reason: RemovalReason::Cancelled, .. } => "cancelled",
                OfferEvent::Removed { reason: RemovalReason::Evicted, .. } => "evicted",
                OfferEvent::Removed { reason: RemovalReason::Expired, .. } => "expired",
            });
            self.emit(NodeEvent::Offer(event));
        }
    }

    fn expire(&mut self) {
        let events = self.book.expire(self.now_ms());
        if events.is_empty() {
            return;
        }
        self.metrics.set_book_entries(self.book.len());
        for e in events {
            self.metrics.book_event("expired");
            self.emit(NodeEvent::Offer(e));
        }
    }

    // ---- discovery and connections -----------------------------------------------------------

    fn start_discovery(&mut self) {
        let mut bootstrap = self.bootstrap.clone();
        bootstrap.shuffle(&mut rand::thread_rng());
        for (peer, addr) in &bootstrap {
            self.swarm.behaviour_mut().kad.add_address(peer, addr.clone());
        }
        for (peer, addr) in bootstrap {
            self.dial_peer(peer, vec![addr]);
        }
        if let Err(e) = self.swarm.behaviour_mut().kad.bootstrap() {
            tracing::debug!("kademlia bootstrap deferred: {e}");
        }
        self.maintain_connections();
    }

    fn dial_peer(&mut self, peer: PeerId, addrs: Vec<Multiaddr>) -> bool {
        let addrs: Vec<Multiaddr> = addrs.into_iter().filter(|a| address_allowed(self.resolved.mode, a)).collect();
        if addrs.is_empty()
            || peer == *self.swarm.local_peer_id()
            || self.dialing.contains(&peer)
            || self.connections.contains_key(&peer)
        {
            return false;
        }
        self.dial_backoff
            .entry(peer)
            .or_insert_with(|| Backoff::new(DIAL_BACKOFF_MIN, DIAL_BACKOFF_MAX))
            .attempted(Instant::now());
        match self.swarm.dial(DialOpts::peer_id(peer).addresses(addrs).build()) {
            Ok(()) => {
                self.dialing.insert(peer);
                true
            }
            Err(e) => {
                tracing::debug!(%peer, error = %e, "dial not started");
                false
            }
        }
    }

    fn can_dial(&self, peer: &PeerId, now: Instant) -> bool {
        peer != self.swarm.local_peer_id()
            && !self.connections.contains_key(peer)
            && !self.dialing.contains(peer)
            && !self.blocked_until.contains_key(peer)
            && self.dial_backoff.get(peer).is_none_or(|b| b.ready(now))
            && self.seed_cooldown.get(peer).is_none_or(|until| *until <= now)
    }

    /// Bootstrap node: hangs up every connection older than the session length, so the node keeps
    /// room for joining nodes. A joining node needs only seconds to get peer addresses through
    /// Kademlia; Kademlia connections this node opened itself expire the same way.
    fn expire_sessions(&mut self) {
        let now = Instant::now();
        let session = self.resolved.session;
        let expired: Vec<PeerId> =
            self.connections.iter().filter(|(_, c)| now.duration_since(c.since) >= session).map(|(p, _)| *p).collect();
        for peer in expired {
            let _ = self.swarm.disconnect_peer_id(peer);
            self.metrics.bootstrap_session("expired");
        }
    }

    /// Bootstrap node: above `max_sessions` incoming sessions, drops the oldest ones.
    fn evict_oldest_sessions(&mut self) {
        let max = self.config.bootstrap.max_sessions as usize;
        let mut inbound: Vec<(Instant, PeerId)> =
            self.connections.iter().filter(|(_, c)| !c.outbound).map(|(p, c)| (c.since, *p)).collect();
        if inbound.len() <= max {
            return;
        }
        inbound.sort();
        let excess = inbound.len() - max;
        for (_, peer) in inbound.into_iter().take(excess) {
            let _ = self.swarm.disconnect_peer_id(peer);
            self.metrics.bootstrap_session("evicted");
        }
    }

    /// Keeps at least `min_peers` connections and `min_outbound` self-dialed connections, choosing
    /// candidates at random and alternating between discovery sources (bootstrap list, known-peers
    /// file, Kademlia routing table).
    fn maintain_connections(&mut self) {
        let now = Instant::now();
        self.unblock_expired(now);
        self.seed_cooldown.retain(|_, until| *until > now);
        if self.resolved.bootstrap_node {
            // No lasting connections to keep: sessions expire on their own (expire_sessions).
            let outbound = self.connections.values().filter(|c| c.outbound).count();
            self.metrics.set_peers(self.connections.len(), outbound);
            return;
        }
        self.enforce_graylist(now);
        self.trim_connections(now);
        self.rotate_outbound(now);

        // Bootstrap nodes hang up within seconds: they do not count towards min_peers/min_outbound.
        let connected = self.connections.keys().filter(|p| !self.seeds.contains(p)).count();
        let outbound = self.connections.iter().filter(|(p, c)| c.outbound && !self.seeds.contains(p)).count();
        self.metrics.set_peers(connected, outbound);
        let c = &self.config.connections;
        if connected < c.min_peers {
            if !self.below_min_reported {
                self.below_min_reported = true;
                self.emit(NodeEvent::BelowMinPeers { connected, min_peers: c.min_peers });
            }
        } else {
            self.below_min_reported = false;
        }

        let want = c.min_peers.saturating_sub(connected).max(c.min_outbound.saturating_sub(outbound));
        let budget = (c.max_pending_outgoing as usize).saturating_sub(self.dialing.len());
        let mut to_dial = want.min(budget);
        if to_dial == 0 {
            return;
        }

        let mut rng = rand::thread_rng();
        let mut sources: Vec<Vec<(PeerId, Vec<Multiaddr>)>> = Vec::with_capacity(3);
        let mut boot: Vec<_> = self.bootstrap.iter().map(|(p, a)| (*p, vec![a.clone()])).collect();
        let mut known: Vec<_> = self.known.iter().map(|(p, k)| (*p, k.addrs.clone())).collect();
        let mut table: Vec<(PeerId, Vec<Multiaddr>)> = Vec::new();
        for bucket in self.swarm.behaviour_mut().kad.kbuckets() {
            for entry in bucket.iter() {
                table.push((*entry.node.key.preimage(), entry.node.value.iter().cloned().collect()));
            }
        }
        for list in [&mut boot, &mut known, &mut table] {
            list.retain(|(p, _)| self.can_dial(p, now));
            list.shuffle(&mut rng);
        }
        sources.push(table);
        sources.push(known);
        sources.push(boot);
        let mut chosen = HashSet::new();
        'outer: while to_dial > 0 {
            let mut progressed = false;
            for src in sources.iter_mut() {
                while let Some((peer, addrs)) = src.pop() {
                    if chosen.insert(peer) {
                        if self.dial_peer(peer, addrs) {
                            to_dial -= 1;
                            progressed = true;
                        }
                        break;
                    }
                }
                if to_dial == 0 {
                    break 'outer;
                }
            }
            if !progressed {
                break;
            }
        }
    }

    /// Outbound peer rotation: every `rotation_interval` (±25 %), one outbound peer connected for
    /// at least [`ROTATION_MIN_AGE`] (or the interval, if shorter) is replaced by a random peer from the Kademlia routing table.
    /// Peers outside every GossipSub mesh go first, lowest score first, so peers that deliver
    /// offers well stay longest; but any outbound peer can be rotated out eventually, so an
    /// attacker who once took the outbound slots does not keep them forever. The replacement is
    /// dialed first and the old peer dropped only once it is connected, so the node never goes
    /// below `min_outbound` because of a rotation.
    fn rotate_outbound(&mut self, now: Instant) {
        let Some(interval) = self.config.rotation_interval() else { return };
        if let Some(r) = &self.rotation {
            if now.duration_since(r.started) >= ROTATION_DIAL_TIMEOUT {
                tracing::debug!(replacement = %r.replacement, "rotation abandoned: replacement did not connect");
                self.rotation = None;
                self.metrics.rotation("timeout");
            }
            return;
        }
        if self.next_rotation.is_none_or(|t| now < t) {
            return;
        }
        let outbound = self.connections.iter().filter(|(p, c)| c.outbound && !self.seeds.contains(p)).count();
        if outbound < self.config.connections.min_outbound {
            // Maintenance is still filling the outbound slots: nothing to rotate yet.
            self.next_rotation = Some(now + ROTATION_RETRY);
            return;
        }
        let gs = &self.swarm.behaviour().gossipsub;
        let mesh: HashSet<PeerId> = gs.all_mesh_peers().copied().collect();
        let candidates: Vec<RotationCandidate> = self
            .connections
            .iter()
            .filter(|(p, c)| c.outbound && !self.seeds.contains(p))
            .map(|(p, c)| RotationCandidate {
                peer: *p,
                in_mesh: mesh.contains(p),
                score: gs.peer_score(p).unwrap_or(0.0),
                age: now.duration_since(c.since),
            })
            .collect();
        let Some(victim) = pick_rotation_victim(&candidates, ROTATION_MIN_AGE.min(interval)) else {
            self.next_rotation = Some(now + ROTATION_RETRY);
            self.metrics.rotation("skipped");
            return;
        };
        let mut table: Vec<(PeerId, Vec<Multiaddr>)> = Vec::new();
        for bucket in self.swarm.behaviour_mut().kad.kbuckets() {
            for entry in bucket.iter() {
                table.push((*entry.node.key.preimage(), entry.node.value.iter().cloned().collect()));
            }
        }
        table.retain(|(p, _)| self.can_dial(p, now) && !self.seeds.contains(p));
        table.shuffle(&mut rand::thread_rng());
        let replacement = table.into_iter().find_map(|(peer, addrs)| self.dial_peer(peer, addrs).then_some(peer));
        match replacement {
            Some(replacement) => {
                tracing::debug!(%victim, %replacement, "rotating an outbound peer");
                self.rotation = Some(Rotation { victim, replacement, started: now });
                self.next_rotation = Some(now + jittered(interval));
            }
            None => {
                self.next_rotation = Some(now + ROTATION_RETRY);
                self.metrics.rotation("skipped");
            }
        }
    }

    /// Completes or abandons a rotation when its replacement connects or fails.
    fn on_rotation_dial(&mut self, peer: PeerId, connected_outbound: Option<bool>) {
        let Some(r) = &self.rotation else { return };
        if r.replacement != peer {
            return;
        }
        let victim = r.victim;
        self.rotation = None;
        match connected_outbound {
            Some(true) => {
                if self.connections.contains_key(&victim) {
                    tracing::debug!(%victim, replacement = %peer, "rotation complete: dropping the old outbound peer");
                    let _ = self.swarm.disconnect_peer_id(victim);
                }
                self.metrics.rotation("ok");
            }
            // The replacement connected to us first (inbound): keep both, no outbound gained.
            Some(false) => self.metrics.rotation("inbound"),
            None => self.metrics.rotation("dial_failed"),
        }
    }

    /// Keeps connection slots free for joining nodes (a low/high watermark connection manager).
    ///
    /// Kademlia queries connect to every peer they contact and GossipSub keeps those connections
    /// open, so without trimming every node fills up to its caps and refuses newcomers; a new node
    /// that only knows the (full) bootstrap nodes would then never join. Above 3/4 of a
    /// configured cap (total or inbound), connections older than [`TRIM_GRACE`] are closed down to
    /// 1/2 of that cap: peers outside every GossipSub mesh first, lowest score first, never going
    /// below `min_peers` connections or `min_outbound` self-dialed ones. At or above a cap the
    /// grace shrinks to [`TRIM_GRACE_FULL`]; the hard limits allow
    /// [`behaviour::EVICTION_HEADROOM`] more connections, so a newcomer is admitted and an older
    /// peer evicted. Runs on every new connection and every maintenance tick.
    fn trim_connections(&mut self, now: Instant) {
        let c = &self.config.connections;
        let (total_cap, in_cap) = (c.max_established as usize, c.max_established_incoming as usize);
        let total = self.connections.len();
        let inbound = self.connections.values().filter(|c| !c.outbound).count();
        let mut outbound_left = total - inbound;
        let total_excess = if total > total_cap * 3 / 4 { total - total_cap / 2 } else { 0 };
        let total_excess = total_excess.min(total.saturating_sub(c.min_peers));
        let in_excess = if inbound > in_cap * 3 / 4 { inbound - in_cap / 2 } else { 0 };
        if total_excess == 0 && in_excess == 0 {
            return;
        }
        let min_outbound = c.min_outbound;
        let nearly_full = total >= total_cap || inbound >= in_cap;
        let grace = if nearly_full { TRIM_GRACE_FULL } else { TRIM_GRACE };
        let gs = &self.swarm.behaviour().gossipsub;
        let mesh: HashSet<PeerId> = gs.all_mesh_peers().copied().collect();
        let mut candidates: Vec<(bool, f64, bool, PeerId)> = self
            .connections
            .iter()
            .filter(|(_, c)| now.duration_since(c.since) >= grace)
            .map(|(p, c)| (mesh.contains(p), gs.peer_score(p).unwrap_or(0.0), c.outbound, *p))
            .collect();
        candidates.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
        let (mut closed, mut closed_in) = (0, 0);
        for (_, _, outbound, peer) in candidates {
            let (need_total, need_in) = (closed < total_excess, closed_in < in_excess);
            if !need_total && !need_in {
                break;
            }
            if outbound {
                if !need_total || outbound_left <= min_outbound {
                    continue;
                }
                outbound_left -= 1;
            } else {
                closed_in += 1;
            }
            closed += 1;
            tracing::debug!(%peer, outbound, total, inbound, "trimming connection");
            let _ = self.swarm.disconnect_peer_id(peer);
        }
    }

    fn enforce_graylist(&mut self, now: Instant) {
        let gs = &self.swarm.behaviour().gossipsub;
        let bad: Vec<PeerId> =
            self.connections.keys().filter(|p| gs.peer_score(p).is_some_and(|s| s < GRAYLIST_THRESHOLD)).copied().collect();
        for peer in bad {
            tracing::warn!(%peer, "peer score below graylist threshold: disconnecting and blocking for 1 hour");
            self.block(peer, now);
        }
    }

    fn block(&mut self, peer: PeerId, now: Instant) {
        self.blocked_until.insert(peer, now + BLOCK_DURATION);
        let b = self.swarm.behaviour_mut();
        b.blocked.block_peer(peer);
        b.kad.remove_peer(&peer);
        self.known.remove(&peer);
        let _ = self.swarm.disconnect_peer_id(peer);
    }

    fn unblock_expired(&mut self, now: Instant) {
        let expired: Vec<PeerId> = self.blocked_until.iter().filter(|(_, t)| **t <= now).map(|(p, _)| *p).collect();
        for p in expired {
            self.blocked_until.remove(&p);
            self.swarm.behaviour_mut().blocked.unblock_peer(p);
        }
    }

    fn save_known_peers(&mut self) {
        if let Err(e) = self.known.save() {
            tracing::warn!(error = %e, "cannot write known-peers file");
        }
    }

    // ---- swarm events ------------------------------------------------------------------------

    fn on_swarm_event(&mut self, event: SwarmEvent<NodeBehaviourEvent>) {
        self.metrics.libp2p.record(&event);
        match event {
            SwarmEvent::Behaviour(NodeBehaviourEvent::Gossipsub(e)) => {
                self.metrics.libp2p.record(&e);
                if let gossipsub::Event::Message { propagation_source, message_id, message } = e {
                    self.on_gossip_message(propagation_source, message_id, message);
                }
            }
            SwarmEvent::Behaviour(NodeBehaviourEvent::Identify(e)) => {
                self.metrics.libp2p.record(&e);
                if let identify::Event::Received { peer_id, info, .. } = e {
                    self.on_identify(peer_id, info);
                }
            }
            SwarmEvent::Behaviour(NodeBehaviourEvent::Kad(e)) => {
                self.metrics.libp2p.record(&e);
                if let kad::Event::RoutingUpdated { peer, .. } = e {
                    tracing::trace!(%peer, "kademlia routing updated");
                }
            }
            SwarmEvent::Behaviour(NodeBehaviourEvent::Ping(e)) => self.metrics.libp2p.record(&e),
            SwarmEvent::Behaviour(_) => {}
            SwarmEvent::ConnectionEstablished { peer_id, endpoint, .. } => {
                self.dialing.remove(&peer_id);
                let outbound = endpoint.is_dialer();
                let addr = endpoint.get_remote_address().clone();
                if let ConnectedPoint::Dialer { address, .. } = &endpoint {
                    self.known.record(peer_id, address, self.now_ms());
                    self.dial_backoff.remove(&peer_id);
                    self.dial_failures.remove(&peer_id);
                }
                self.connections.insert(peer_id, ConnInfo { outbound, addr, since: Instant::now() });
                tracing::debug!(peer = %peer_id, outbound, "connected");
                self.emit(NodeEvent::PeerConnected { peer: peer_id, outbound });
                if self.resolved.bootstrap_node {
                    self.evict_oldest_sessions();
                } else {
                    self.on_rotation_dial(peer_id, Some(outbound));
                    self.trim_connections(Instant::now());
                }
            }
            SwarmEvent::ConnectionClosed { peer_id, num_established, cause, .. } => {
                if num_established == 0 {
                    self.connections.remove(&peer_id);
                    if self.seeds.contains(&peer_id) {
                        self.seed_cooldown.insert(peer_id, Instant::now() + SEED_COOLDOWN);
                    }
                    tracing::debug!(peer = %peer_id, ?cause, "disconnected");
                    self.emit(NodeEvent::PeerDisconnected { peer: peer_id });
                }
            }
            SwarmEvent::OutgoingConnectionError { peer_id: Some(peer), error, .. } => {
                self.dialing.remove(&peer);
                self.on_rotation_dial(peer, None);
                tracing::debug!(%peer, %error, "outgoing connection failed");
                let failures = self.dial_failures.entry(peer).or_default();
                *failures += 1;
                if *failures >= MAX_DIAL_FAILURES {
                    self.known.remove(&peer);
                }
            }
            SwarmEvent::IncomingConnectionError { error: ListenError::Denied { cause }, .. } => {
                tracing::debug!(%cause, "incoming connection denied");
                self.metrics.connection_denied();
            }
            SwarmEvent::NewListenAddr { address, .. } => tracing::info!(%address, "listening"),
            SwarmEvent::ExternalAddrConfirmed { address } => tracing::debug!(%address, "external address confirmed"),
            _ => {}
        }
    }

    fn on_identify(&mut self, peer: PeerId, info: identify::Info) {
        if info.protocol_version != IDENTIFY_PROTOCOL {
            tracing::debug!(%peer, version = %info.protocol_version, "peer speaks another protocol version: disconnecting");
            let _ = self.swarm.disconnect_peer_id(peer);
            return;
        }
        if info.agent_version.ends_with(behaviour::BOOTSTRAP_AGENT_SUFFIX) {
            self.seeds.insert(peer);
        }
        if !info.protocols.contains(&KAD_PROTOCOL) {
            return;
        }
        let mode = self.resolved.mode;
        for addr in info.listen_addrs.iter().map(without_peer_id).filter(|a| address_allowed(mode, a)) {
            self.swarm.behaviour_mut().kad.add_address(&peer, addr);
        }
    }
}

// ---- rotation helpers ----------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RotationCandidate {
    peer: PeerId,
    in_mesh: bool,
    score: f64,
    age: Duration,
}

/// The outbound peer a rotation replaces: among peers connected for at least `min_age`, those
/// outside every mesh first, then the lowest score.
fn pick_rotation_victim(candidates: &[RotationCandidate], min_age: Duration) -> Option<PeerId> {
    candidates
        .iter()
        .filter(|c| c.age >= min_age)
        .min_by(|a, b| a.in_mesh.cmp(&b.in_mesh).then(a.score.total_cmp(&b.score)))
        .map(|c| c.peer)
}

/// `interval` ±25 %, so nodes started together do not rotate in step.
fn jittered(interval: Duration) -> Duration {
    interval.mul_f64(rand::thread_rng().gen_range(0.75..1.25))
}

// ---- setup helpers -------------------------------------------------------------------------------

fn build_swarm(
    key: Keypair,
    config: &Config,
    resolved: &Resolved,
    registry: &mut prometheus_client::registry::Registry,
) -> Result<Swarm<NodeBehaviour>, NodeError> {
    let idle = config.idle_timeout();
    let transport = crate::transport::build(&key, resolved)?;
    let behaviour = behaviour::build(&key, config)?;
    let swarm = SwarmBuilder::with_existing_identity(key)
        .with_tokio()
        .with_other_transport(|_| transport)
        .unwrap_or_else(|never| match never {})
        .with_bandwidth_metrics(registry)
        .with_behaviour(|_| behaviour)
        .unwrap_or_else(|never| match never {})
        .with_swarm_config(|c| c.with_idle_connection_timeout(idle))
        .build();
    Ok(swarm)
}

/// Starts every listener and waits until each reports an address or fails, so bind errors are
/// returned by `Node::start` instead of being logged later.
async fn start_listeners(swarm: &mut Swarm<NodeBehaviour>, resolved: &Resolved) -> Result<(), NodeError> {
    let mut pending = HashMap::new();
    for addr in &resolved.listen {
        let id =
            swarm.listen_on(addr.clone()).map_err(|e| NodeError::Listen { addr: addr.to_string(), reason: e.to_string() })?;
        pending.insert(id, addr.clone());
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !pending.is_empty() {
        let Ok(event) = tokio::time::timeout_at(deadline, swarm.select_next_some()).await else {
            break;
        };
        match event {
            SwarmEvent::NewListenAddr { listener_id, address } => {
                tracing::info!(%address, "listening");
                pending.remove(&listener_id);
            }
            SwarmEvent::ListenerClosed { listener_id, reason: Err(e), .. }
            | SwarmEvent::ListenerError { listener_id, error: e } => {
                let addr = pending.remove(&listener_id).map(|a| a.to_string()).unwrap_or_default();
                return Err(NodeError::Listen { addr, reason: e.to_string() });
            }
            _ => {}
        }
    }
    if let Some(addr) = pending.values().next() {
        return Err(NodeError::Listen { addr: addr.to_string(), reason: "listener did not start within 5 s".into() });
    }
    if resolved.mode == NetworkMode::Tor {
        for a in swarm.listeners() {
            tracing::info!(listen = %a, "tor mode: onion service must forward to this address");
        }
    }
    Ok(())
}

fn prepare_data_dir(dir: &Path) -> Result<(), NodeError> {
    std::fs::create_dir_all(dir).map_err(|e| NodeError::DataDir(format!("{}: {e}", dir.display())))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

/// Loads the libp2p node key, creating it with `0600` permissions on first start.
fn load_or_create_key(path: &Path) -> Result<Keypair, NodeError> {
    match std::fs::read(path) {
        Ok(bytes) => Keypair::from_protobuf_encoding(&bytes).map_err(|e| NodeError::NodeKey(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let key = Keypair::generate_ed25519();
            let bytes = key.to_protobuf_encoding().map_err(|e| NodeError::NodeKey(e.to_string()))?;
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            use std::io::Write;
            let mut f = opts.open(path).map_err(|e| NodeError::NodeKey(format!("{}: {e}", path.display())))?;
            f.write_all(&bytes).map_err(|e| NodeError::NodeKey(e.to_string()))?;
            Ok(key)
        }
        Err(e) => Err(NodeError::NodeKey(format!("{}: {e}", path.display()))),
    }
}

#[cfg(test)]
mod rotation_tests {
    use super::*;

    fn cand(in_mesh: bool, score: f64, age_s: u64) -> RotationCandidate {
        RotationCandidate { peer: PeerId::random(), in_mesh, score, age: Duration::from_secs(age_s) }
    }

    #[test]
    fn victim_is_oldest_enough_non_mesh_lowest_score() {
        let min = Duration::from_secs(600);
        let young_bad = cand(false, -50.0, 30);
        let mesh_low = cand(true, -5.0, 900);
        let free_high = cand(false, 8.0, 900);
        let free_low = cand(false, 1.0, 700);
        let all = [young_bad.clone(), mesh_low.clone(), free_high, free_low.clone()];
        // Too young peers are never chosen; non-mesh beats mesh even with a better score.
        assert_eq!(pick_rotation_victim(&all, min), Some(free_low.peer));
        // With only mesh peers old enough, the lowest-scoring one goes.
        let only_mesh = [young_bad, mesh_low.clone(), cand(true, 3.0, 900)];
        assert_eq!(pick_rotation_victim(&only_mesh, min), Some(mesh_low.peer));
        assert_eq!(pick_rotation_victim(&[cand(false, 0.0, 10)], min), None);
        assert_eq!(pick_rotation_victim(&[], min), None);
    }

    #[test]
    fn jitter_stays_within_25_percent() {
        let base = Duration::from_secs(2700);
        for _ in 0..1000 {
            let j = jittered(base);
            assert!(j >= base.mul_f64(0.75) && j < base.mul_f64(1.25), "{j:?}");
        }
    }
}
