//! JSON-RPC 2.0 API of `p2p-offers`, served with `jsonrpsee` on a loopback TCP port. The same
//! port answers WebSocket clients (all calls, plus the event subscription) and plain HTTP POST
//! (all calls except the subscription). It offers the same calls as the gRPC API.
//!
//! ```text
//! → {"jsonrpc":"2.0","id":1,"method":"offers","params":{"market":"KAS-BTC"}}
//! ← {"jsonrpc":"2.0","id":1,"result":{"books":[...]}}
//! → {"jsonrpc":"2.0","id":2,"method":"subscribeEvents","params":{"market":"KAS-BTC"}}
//! ← {"jsonrpc":"2.0","id":2,"result":"<subscription id>"}
//! ← {"jsonrpc":"2.0","method":"event","params":{"subscription":"<id>","result":{"kind":"book_added",...}}}
//! ```
//!
//! Authentication: the cookie (contents of `<data_dir>/.cookie`) in the `authorization` header,
//! or, for browsers that cannot set headers on a WebSocket, in the `token` query parameter
//! (`ws://127.0.0.1:9470/?token=<cookie>`). A request carrying an `Origin` header (sent by every
//! browser) is refused unless that origin is listed in `jsonrpc.allowed_origins`, so a web page
//! cannot reach the daemon on its own.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use jsonrpsee::server::{
    HttpBody, HttpRequest, HttpResponse, PendingSubscriptionSink, RpcModule, Server, ServerConfig, ServerHandle,
    SubscriptionMessage,
};
use jsonrpsee::types::{ErrorObjectOwned, Params};
use offer_node::{NodeError, NodeEvent, NodeHandle, OfferEvent, RemovalReason, StoredBook};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::broadcast::error::RecvError;

use crate::{AUTH_HEADER, constant_time_eq};

/// Largest request body. A signed envelope is at most 4 KiB, 8 KiB as hex.
pub const MAX_REQUEST_BYTES: u32 = 64 * 1024;
/// Largest response body: `offers` on a full book can be large.
pub const MAX_RESPONSE_BYTES: u32 = 256 * 1024 * 1024;
/// Concurrent connections.
pub const MAX_CONNECTIONS: u32 = 64;

/// Error codes: JSON-RPC's "invalid params", and an application range for node errors.
pub mod codes {
    pub const INVALID_PARAMS: i32 = -32602;
    pub const NOT_ENOUGH_PEERS: i32 = 1001;
    pub const SHUTTING_DOWN: i32 = 1002;
    pub const INTERNAL: i32 = 1003;
}

fn error(code: i32, message: impl Into<String>) -> ErrorObjectOwned {
    ErrorObjectOwned::owned(code, message.into(), None::<()>)
}

fn to_error(e: NodeError) -> ErrorObjectOwned {
    let code = match e {
        NodeError::Validation(_) | NodeError::InvalidMarket(_) => codes::INVALID_PARAMS,
        NodeError::InsufficientPeers(_) => codes::NOT_ENOUGH_PEERS,
        NodeError::Shutdown => codes::SHUTTING_DOWN,
        _ => codes::INTERNAL,
    };
    error(code, e.to_string())
}

fn parse<T: for<'de> Deserialize<'de>>(params: &Params<'_>) -> Result<T, ErrorObjectOwned> {
    params.parse::<T>().map_err(|e| error(codes::INVALID_PARAMS, e.message().to_string()))
}

#[derive(Debug, Deserialize)]
struct MarketParams {
    market: String,
}

#[derive(Debug, Deserialize)]
struct PublishParams {
    /// The signed `Envelope` (protobuf bytes), hex-encoded.
    envelope_hex: String,
}

#[derive(Debug, Deserialize)]
struct OffersParams {
    market: String,
    /// Only books with this side (e.g. `sat2kas`); empty or absent for all.
    #[serde(default)]
    swap_type: String,
}

#[derive(Debug, Default, Deserialize)]
struct EventsParams {
    /// Only offer events of this market; empty or absent for all. Connectivity events are always sent.
    #[serde(default)]
    market: String,
}

/// A stored book as JSON. `satkas_payload` is the satkas `server_ping` payload, ready for
/// `Orderbook.replace_maker(maker_pubkey_hex, payload["swap_endpoint"], payload)`.
pub fn book_json(b: &StoredBook) -> Value {
    json!({
        "maker_pubkey_hex": b.key.maker.pubkey_hex(),
        "key_type": b.key.maker.key_type.as_str_name(),
        "market": b.key.market,
        "sequence": b.book.sequence,
        "created_at_ms": b.book.created_at_ms,
        "expires_at_ms": b.book.expires_at_ms,
        "received_at_ms": b.received_at_ms,
        "swap_endpoint": b.book.swap_endpoint,
        "envelope_hex": hex::encode(&b.envelope),
        "satkas_payload": b.to_satkas_payload(),
    })
}

/// A node event as JSON; `None` filters it out.
pub fn event_json(event: &NodeEvent, market_filter: &str) -> Option<Value> {
    let wanted = |m: &str| market_filter.is_empty() || market_filter == m;
    Some(match event {
        NodeEvent::Offer(OfferEvent::Added(b)) if wanted(&b.key.market) => json!({"kind": "book_added", "book": book_json(b)}),
        NodeEvent::Offer(OfferEvent::Updated(b)) if wanted(&b.key.market) => {
            json!({"kind": "book_updated", "book": book_json(b)})
        }
        NodeEvent::Offer(OfferEvent::Removed { key, reason }) if wanted(&key.market) => json!({
            "kind": "book_removed",
            "maker_pubkey_hex": key.maker.pubkey_hex(),
            "key_type": key.maker.key_type.as_str_name(),
            "market": key.market,
            "reason": match reason {
                RemovalReason::Expired => "expired",
                RemovalReason::Cancelled => "cancelled",
                RemovalReason::Evicted => "evicted",
            },
        }),
        NodeEvent::Offer(_) => return None,
        NodeEvent::PeerConnected { peer, outbound } => {
            json!({"kind": "peer_connected", "peer_id": peer.to_string(), "outbound": outbound})
        }
        NodeEvent::PeerDisconnected { peer } => json!({"kind": "peer_disconnected", "peer_id": peer.to_string()}),
        NodeEvent::BelowMinPeers { connected, min_peers } => {
            json!({"kind": "below_min_peers", "connected": connected, "min_peers": min_peers})
        }
        NodeEvent::PublishFailed { market, reason } => json!({"kind": "publish_failed", "market": market, "reason": reason}),
    })
}

async fn status_json(handle: &NodeHandle) -> Result<Value, NodeError> {
    let s = handle.status().await?;
    Ok(json!({
        "peer_id": s.peer_id.to_string(),
        "network_mode": s.mode.to_string(),
        "bootstrap_node": s.bootstrap_node,
        "connected_peers": s.connected_peers,
        "outbound_peers": s.outbound_peers,
        "listen_addresses": s.listen_addresses.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "external_addresses": s.external_addresses.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
        "subscriptions": s.subscriptions,
        "mesh": s.mesh.iter().map(|m| json!({
            "market": m.market, "mesh_peers": m.mesh_peers, "topic_peers": m.topic_peers,
        })).collect::<Vec<_>>(),
        "book_entries": s.book_entries,
        "book_per_market": s.book_per_market.iter().map(|(m, n)| json!({"market": m, "books": n})).collect::<Vec<_>>(),
        "known_peers": s.known_peers,
        "routing_table_peers": s.routing_table_peers,
        "peers": s.peers.iter().map(|p| json!({
            "peer_id": p.peer.to_string(), "outbound": p.outbound, "address": p.address.to_string(), "score": p.score,
        })).collect::<Vec<_>>(),
    }))
}

/// Forwards node events to one subscriber until it unsubscribes or disconnects.
async fn follow_events(pending: PendingSubscriptionSink, handle: Arc<NodeHandle>, market: String) {
    let mut rx = handle.events();
    let Ok(sink) = pending.accept().await else { return };
    loop {
        let event = tokio::select! {
            r = rx.recv() => match r {
                Ok(event) => match event_json(&event, &market) {
                    Some(v) => v,
                    None => continue,
                },
                Err(RecvError::Lagged(missed)) => json!({"kind": "lagged", "missed": missed}),
                Err(RecvError::Closed) => return,
            },
            _ = sink.closed() => return,
        };
        let Ok(raw) = serde_json::value::to_raw_value(&event) else { continue };
        if sink.send(SubscriptionMessage::from(raw)).await.is_err() {
            return;
        }
    }
}

/// The API methods.
pub fn rpc_module(handle: NodeHandle) -> RpcModule<NodeHandle> {
    let mut m = RpcModule::new(handle);
    let ok = || json!({});
    m.register_async_method("subscribe", move |params, h, _| async move {
        let p: MarketParams = parse(&params)?;
        h.subscribe(&p.market).await.map_err(to_error)?;
        Ok::<_, ErrorObjectOwned>(ok())
    })
    .expect("unique method");
    m.register_async_method("unsubscribe", move |params, h, _| async move {
        let p: MarketParams = parse(&params)?;
        h.unsubscribe(&p.market).await.map_err(to_error)?;
        Ok::<_, ErrorObjectOwned>(ok())
    })
    .expect("unique method");
    m.register_async_method("publishSigned", move |params, h, _| async move {
        let p: PublishParams = parse(&params)?;
        let envelope =
            hex::decode(p.envelope_hex.trim()).map_err(|e| error(codes::INVALID_PARAMS, format!("envelope_hex: {e}")))?;
        h.publish_signed(envelope).await.map_err(to_error)?;
        Ok::<_, ErrorObjectOwned>(ok())
    })
    .expect("unique method");
    m.register_async_method("offers", |params, h, _| async move {
        let p: OffersParams = parse(&params)?;
        let books = h.offers(&p.market).await.map_err(to_error)?;
        let books: Vec<Value> =
            books.iter().filter(|b| p.swap_type.is_empty() || b.side(&p.swap_type).is_some()).map(book_json).collect();
        Ok::<_, ErrorObjectOwned>(json!({ "books": books }))
    })
    .expect("unique method");
    m.register_async_method("status", |_, h, _| async move { status_json(&h).await.map_err(to_error) }).expect("unique method");
    m.register_method("contactAddresses", |_, h, _| {
        let addresses: Vec<String> = h.contact_addresses().iter().map(|a| a.to_string()).collect();
        json!({ "addresses": addresses })
    })
    .expect("unique method");
    m.register_method("metrics", |_, h, _| json!({ "openmetrics": h.metrics().render() })).expect("unique method");
    m.register_subscription("subscribeEvents", "event", "unsubscribeEvents", |params, pending, h, _| async move {
        let p: EventsParams = params.parse::<Option<EventsParams>>().ok().flatten().unwrap_or_default();
        follow_events(pending, h, p.market).await;
    })
    .expect("unique method");
    m
}

/// HTTP layer in front of every request (the WebSocket upgrade included): cookie and origin checks.
#[derive(Clone)]
struct AuthLayer {
    /// `None`: no cookie required (`api.require_cookie = false`).
    cookie: Option<Arc<str>>,
    allowed_origins: Arc<[String]>,
}

impl<S> tower::Layer<S> for AuthLayer {
    type Service = Auth<S>;

    fn layer(&self, inner: S) -> Auth<S> {
        Auth { inner, layer: self.clone() }
    }
}

#[derive(Clone)]
struct Auth<S> {
    inner: S,
    layer: AuthLayer,
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl<S> Auth<S> {
    fn refusal<B>(&self, req: &HttpRequest<B>) -> Option<HttpResponse> {
        if let Some(origin) = req.headers().get(http::header::ORIGIN) {
            let allowed = origin.to_str().is_ok_and(|o| self.layer.allowed_origins.iter().any(|a| a == o));
            if !allowed {
                return Some(plain(http::StatusCode::FORBIDDEN, "origin not allowed"));
            }
        }
        let Some(cookie) = &self.layer.cookie else { return None };
        let cookie = cookie.as_bytes();
        let in_header = req.headers().get(AUTH_HEADER).is_some_and(|v| constant_time_eq(v.as_bytes(), cookie));
        let in_query = req.uri().query().is_some_and(|q| {
            q.split('&').filter_map(|kv| kv.strip_prefix("token=")).any(|t| constant_time_eq(t.as_bytes(), cookie))
        });
        if in_header || in_query { None } else { Some(plain(http::StatusCode::UNAUTHORIZED, "missing or wrong cookie")) }
    }
}

fn plain(status: http::StatusCode, text: &'static str) -> HttpResponse {
    let mut resp = HttpResponse::new(HttpBody::from(text));
    *resp.status_mut() = status;
    resp
}

impl<S, B> tower::Service<HttpRequest<B>> for Auth<S>
where
    S: tower::Service<HttpRequest<B>, Response = HttpResponse, Error = BoxError>,
    S::Future: Send + 'static,
{
    type Response = HttpResponse;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<HttpResponse, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<B>) -> Self::Future {
        if let Some(refusal) = self.refusal(&req) {
            return Box::pin(async move { Ok(refusal) });
        }
        Box::pin(self.inner.call(req))
    }
}

/// A started JSON-RPC server.
pub struct JsonRpcServer {
    handle: ServerHandle,
    local_addr: SocketAddr,
}

impl JsonRpcServer {
    /// Binds `addr` (loopback only; the config refuses anything else) and starts serving.
    pub async fn start(
        node: NodeHandle,
        addr: SocketAddr,
        cookie: Option<String>,
        allowed_origins: Vec<String>,
    ) -> io::Result<Self> {
        let config = ServerConfig::builder()
            .max_request_body_size(MAX_REQUEST_BYTES)
            .max_response_body_size(MAX_RESPONSE_BYTES)
            .max_connections(MAX_CONNECTIONS)
            .build();
        let auth = AuthLayer { cookie: cookie.map(Into::into), allowed_origins: allowed_origins.into() };
        let server = Server::builder()
            .set_config(config)
            .set_http_middleware(tower::ServiceBuilder::new().layer(auth))
            .build(addr)
            .await?;
        let local_addr = server.local_addr()?;
        let handle = server.start(rpc_module(node));
        tracing::info!(addr = %local_addr, "JSON-RPC API listening");
        Ok(Self { handle, local_addr })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stops accepting connections and closes the open ones.
    pub async fn stop(self) {
        let _ = self.handle.stop();
        self.handle.stopped().await;
    }
}
