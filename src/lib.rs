//! APIs of `p2p-offers`, both with cookie authentication: gRPC over a Unix domain socket (this
//! module) and JSON-RPC 2.0 over a loopback WebSocket or HTTP ([`jsonrpc`]).

#![forbid(unsafe_code)]

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use futures::{Stream, StreamExt};
use hyper_util::rt::TokioIo;
use offer_node::{NodeError, NodeEvent, NodeHandle, OfferEvent, RemovalReason, StoredBook};
use tokio::net::{UnixListener, UnixStream};
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::{BroadcastStream, UnixListenerStream};
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint, Server, Uri};
use tonic::{Request, Response, Status};

pub mod jsonrpc;

/// Generated API types (package `offers.api.v1`).
pub mod pb {
    #![allow(clippy::all)]
    tonic::include_proto!("offers.api.v1");
}

use pb::offer_node_client::OfferNodeClient;
use pb::offer_node_server::{OfferNode, OfferNodeServer};

/// Metadata key carrying the cookie.
pub const AUTH_HEADER: &str = "authorization";
/// Cookie file name inside the data directory.
pub const COOKIE_FILE: &str = ".cookie";
/// Time open API connections get to finish after a shutdown signal.
pub const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Writes a fresh random 32-byte cookie (hex) to `<data_dir>/.cookie` with `0600` permissions.
pub fn write_cookie(data_dir: &Path) -> io::Result<String> {
    let cookie = hex::encode(rand::random::<[u8; 32]>());
    let path = data_dir.join(COOKIE_FILE);
    let _ = std::fs::remove_file(&path);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    use std::io::Write;
    opts.open(&path)?.write_all(cookie.as_bytes())?;
    Ok(cookie)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Server-side check of the cookie; `None` lets every request through (`api.require_cookie =
/// false`).
#[derive(Clone)]
pub struct CookieCheck {
    cookie: Option<String>,
}

impl Interceptor for CookieCheck {
    fn call(&mut self, req: Request<()>) -> Result<Request<()>, Status> {
        let Some(cookie) = &self.cookie else { return Ok(req) };
        match req.metadata().get(AUTH_HEADER) {
            Some(v) if constant_time_eq(v.as_bytes(), cookie.as_bytes()) => Ok(req),
            _ => Err(Status::unauthenticated("missing or wrong cookie")),
        }
    }
}

/// Client-side attachment of the cookie.
#[derive(Clone)]
pub struct CookieAuth {
    value: MetadataValue<tonic::metadata::Ascii>,
}

impl Interceptor for CookieAuth {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        req.metadata_mut().insert(AUTH_HEADER, self.value.clone());
        Ok(req)
    }
}

pub type Client = OfferNodeClient<InterceptedService<Channel, CookieAuth>>;

/// Connects to a daemon socket, authenticating with `cookie`.
pub async fn connect(socket: &Path, cookie: &str) -> Result<Client, Box<dyn std::error::Error + Send + Sync>> {
    let socket: PathBuf = socket.to_path_buf();
    // The URI is required by tonic but unused: every connection goes to the Unix socket.
    let channel = Endpoint::try_from("http://localhost")?
        .connect_with_connector(tower::service_fn(move |_: Uri| {
            let socket = socket.clone();
            async move { Ok::<_, io::Error>(TokioIo::new(UnixStream::connect(socket).await?)) }
        }))
        .await?;
    let value = MetadataValue::try_from(cookie)?;
    Ok(OfferNodeClient::with_interceptor(channel, CookieAuth { value }))
}

/// Serves the API on `socket` until `shutdown` resolves. The socket is created with `0600`
/// permissions and removed on exit.
/// `cookie: None` serves without authentication (`api.require_cookie = false`).
pub async fn serve(
    handle: NodeHandle,
    socket: &Path,
    cookie: Option<String>,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    remove_stale_socket(socket)?;
    let listener = UnixListener::bind(socket)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
    }
    tracing::info!(socket = %socket.display(), "API listening");
    let service = OfferNodeServer::with_interceptor(Api { handle }, CookieCheck { cookie });
    // Graceful shutdown waits for open connections (e.g. a client following Events), so after
    // the signal the server gets SHUTDOWN_GRACE to finish before it is dropped.
    let (signalled_tx, signalled_rx) = tokio::sync::oneshot::channel::<()>();
    let signal = async move {
        shutdown.await;
        let _ = signalled_tx.send(());
    };
    let server = Server::builder().add_service(service).serve_with_incoming_shutdown(UnixListenerStream::new(listener), signal);
    tokio::pin!(server);
    let result = tokio::select! {
        r = &mut server => r.map_err(io::Error::other),
        _ = async {
            if signalled_rx.await.is_ok() {
                tokio::time::sleep(SHUTDOWN_GRACE).await;
            } else {
                futures::future::pending::<()>().await;
            }
        } => {
            tracing::warn!("API clients still connected after {SHUTDOWN_GRACE:?}: closing them");
            Ok(())
        }
    };
    let _ = std::fs::remove_file(socket);
    result
}

fn remove_stale_socket(socket: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(socket) {
        Ok(meta) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::FileTypeExt;
                if !meta.file_type().is_socket() {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("{} exists and is not a socket", socket.display()),
                    ));
                }
            }
            let _ = meta;
            std::fs::remove_file(socket)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// The API implementation: a thin mapping onto [`NodeHandle`].
pub struct Api {
    handle: NodeHandle,
}

impl Api {
    pub fn new(handle: NodeHandle) -> Self {
        Self { handle }
    }
}

fn to_status(e: NodeError) -> Status {
    match e {
        NodeError::Validation(_) | NodeError::InvalidMarket(_) => Status::invalid_argument(e.to_string()),
        NodeError::InsufficientPeers(_) => Status::failed_precondition(e.to_string()),
        NodeError::Shutdown => Status::unavailable(e.to_string()),
        other => Status::internal(other.to_string()),
    }
}

pub fn stored_book_to_pb(b: &StoredBook) -> pb::StoredBook {
    pb::StoredBook {
        book: Some(b.book.clone()),
        envelope: b.envelope.clone(),
        received_at_ms: b.received_at_ms,
        maker_pubkey_hex: b.key.maker.pubkey_hex(),
        satkas_payload_json: b.to_satkas_payload().to_string(),
    }
}

/// Maps a node event to the API; `None` filters it out.
pub fn event_to_pb(event: &NodeEvent, market_filter: &str) -> Option<pb::NodeEvent> {
    use pb::node_event::Kind;
    let wanted = |m: &str| market_filter.is_empty() || market_filter == m;
    let kind = match event {
        NodeEvent::Offer(OfferEvent::Added(b)) if wanted(&b.key.market) => Kind::BookAdded(stored_book_to_pb(b)),
        NodeEvent::Offer(OfferEvent::Updated(b)) if wanted(&b.key.market) => Kind::BookUpdated(stored_book_to_pb(b)),
        NodeEvent::Offer(OfferEvent::Removed { key, reason }) if wanted(&key.market) => Kind::BookRemoved(pb::BookRemoved {
            key_type: key.maker.key_type as i32,
            maker_pubkey_hex: key.maker.pubkey_hex(),
            market: key.market.clone(),
            reason: match reason {
                RemovalReason::Expired => pb::book_removed::Reason::Expired as i32,
                RemovalReason::Cancelled => pb::book_removed::Reason::Cancelled as i32,
                RemovalReason::Evicted => pb::book_removed::Reason::Evicted as i32,
            },
        }),
        NodeEvent::Offer(_) => return None,
        NodeEvent::PeerConnected { peer, outbound } => {
            Kind::PeerConnected(pb::PeerEvent { peer_id: peer.to_string(), outbound: *outbound })
        }
        NodeEvent::PeerDisconnected { peer } => {
            Kind::PeerDisconnected(pb::PeerEvent { peer_id: peer.to_string(), outbound: false })
        }
        NodeEvent::BelowMinPeers { connected, min_peers } => {
            Kind::BelowMinPeers(pb::BelowMinPeers { connected: *connected as u32, min_peers: *min_peers as u32 })
        }
        NodeEvent::PublishFailed { market, reason } => {
            Kind::PublishFailed(pb::PublishFailed { market: market.clone(), reason: reason.clone() })
        }
    };
    Some(pb::NodeEvent { kind: Some(kind) })
}

type EventStream = Pin<Box<dyn Stream<Item = Result<pb::NodeEvent, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl OfferNode for Api {
    async fn subscribe(&self, req: Request<pb::MarketRequest>) -> Result<Response<pb::Empty>, Status> {
        self.handle.subscribe(&req.into_inner().market).await.map_err(to_status)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn unsubscribe(&self, req: Request<pb::MarketRequest>) -> Result<Response<pb::Empty>, Status> {
        self.handle.unsubscribe(&req.into_inner().market).await.map_err(to_status)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn publish_signed(&self, req: Request<pb::PublishSignedRequest>) -> Result<Response<pb::Empty>, Status> {
        self.handle.publish_signed(req.into_inner().envelope).await.map_err(to_status)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn offers(&self, req: Request<pb::OffersRequest>) -> Result<Response<pb::OffersResponse>, Status> {
        let req = req.into_inner();
        let books = self.handle.offers(&req.market).await.map_err(to_status)?;
        let books = books
            .iter()
            .filter(|b| req.swap_type.is_empty() || b.side(&req.swap_type).is_some())
            .map(stored_book_to_pb)
            .collect();
        Ok(Response::new(pb::OffersResponse { books }))
    }

    type EventsStream = EventStream;

    async fn events(&self, req: Request<pb::EventsRequest>) -> Result<Response<Self::EventsStream>, Status> {
        let market = req.into_inner().market;
        let stream = BroadcastStream::new(self.handle.events()).filter_map(move |item| {
            let out = match item {
                Ok(event) => event_to_pb(&event, &market).map(Ok),
                Err(BroadcastStreamRecvError::Lagged(missed)) => {
                    Some(Ok(pb::NodeEvent { kind: Some(pb::node_event::Kind::Lagged(pb::Lagged { missed })) }))
                }
            };
            futures::future::ready(out)
        });
        Ok(Response::new(Box::pin(stream)))
    }

    async fn status(&self, _req: Request<pb::Empty>) -> Result<Response<pb::NodeStatus>, Status> {
        let s = self.handle.status().await.map_err(to_status)?;
        Ok(Response::new(pb::NodeStatus {
            peer_id: s.peer_id.to_string(),
            network_mode: s.mode.to_string(),
            bootstrap_node: s.bootstrap_node,
            connected_peers: s.connected_peers as u32,
            outbound_peers: s.outbound_peers as u32,
            listen_addresses: s.listen_addresses.iter().map(|a| a.to_string()).collect(),
            external_addresses: s.external_addresses.iter().map(|a| a.to_string()).collect(),
            subscriptions: s.subscriptions,
            mesh: s
                .mesh
                .iter()
                .map(|m| pb::MeshInfo {
                    market: m.market.clone(),
                    mesh_peers: m.mesh_peers as u32,
                    topic_peers: m.topic_peers as u32,
                })
                .collect(),
            book_entries: s.book_entries as u64,
            book_per_market: s
                .book_per_market
                .iter()
                .map(|(m, n)| pb::MarketSize { market: m.clone(), books: *n as u64 })
                .collect(),
            known_peers: s.known_peers as u32,
            routing_table_peers: s.routing_table_peers as u32,
            peers: s
                .peers
                .iter()
                .map(|p| pb::PeerInfo {
                    peer_id: p.peer.to_string(),
                    outbound: p.outbound,
                    address: p.address.to_string(),
                    score: p.score,
                })
                .collect(),
        }))
    }

    async fn contact_addresses(&self, _req: Request<pb::Empty>) -> Result<Response<pb::ContactAddressesResponse>, Status> {
        Ok(Response::new(pb::ContactAddressesResponse {
            addresses: self.handle.contact_addresses().iter().map(|a| a.to_string()).collect(),
        }))
    }

    async fn metrics(&self, _req: Request<pb::Empty>) -> Result<Response<pb::MetricsResponse>, Status> {
        Ok(Response::new(pb::MetricsResponse { openmetrics: self.handle.metrics().render() }))
    }
}
