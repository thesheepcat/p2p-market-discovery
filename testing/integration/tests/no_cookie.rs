//! `api.require_cookie = false` (local development and testing): both APIs accept requests
//! without the cookie, and the JSON-RPC origin check still applies.

use std::time::Duration;

use discovery_integration_tests::free_port;
use discovery_node::{Config, Node};
use http::{HeaderMap, HeaderValue};
use jsonrpsee::core::client::ClientT;
use jsonrpsee::http_client::HttpClientBuilder;
use jsonrpsee::rpc_params;
use jsonrpsee::ws_client::WsClientBuilder;
use p2p_market_discovery::jsonrpc::JsonRpcServer;
use p2p_market_discovery::pb;
use serde_json::Value;

const ALLOWED_ORIGIN: &str = "app://taker";

fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
    let mut h = HeaderMap::new();
    for (k, v) in pairs {
        h.insert(*k, HeaderValue::from_str(v).unwrap());
    }
    h
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn apis_without_cookie() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config::clearnet_for_tests(dir.path(), format!("127.0.0.1:{}", free_port()).parse().unwrap());
    let (node, handle) = Node::start(cfg.clone()).await.unwrap();

    // gRPC served without a cookie: a wrong or an empty cookie is ignored.
    let socket = cfg.api_socket_path();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn({
        let (socket, handle) = (socket.clone(), handle.clone());
        async move {
            p2p_market_discovery::serve(handle, &socket, None, async {
                let _ = stop_rx.await;
            })
            .await
        }
    });
    for _ in 0..100 {
        if socket.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for cookie in ["not-the-cookie", ""] {
        let mut client = p2p_market_discovery::connect(&socket, cookie).await.unwrap();
        let status = client.status(pb::Empty {}).await.unwrap().into_inner();
        assert_eq!(status.peer_id, handle.peer_id().to_string());
    }

    // JSON-RPC served without a cookie.
    let rpc =
        JsonRpcServer::start(handle.clone(), "127.0.0.1:0".parse().unwrap(), None, vec![ALLOWED_ORIGIN.into()]).await.unwrap();
    let addr = rpc.local_addr();

    // Accepted: no authorization header and no token, over HTTP and WebSocket.
    let http = HttpClientBuilder::default().build(format!("http://{addr}")).unwrap();
    let s: Value = http.request("status", rpc_params![]).await.unwrap();
    assert_eq!(s["peer_id"], handle.peer_id().to_string());
    let ws = WsClientBuilder::default().build(format!("ws://{addr}")).await.unwrap();
    let s: Value = ws.request("status", rpc_params![]).await.unwrap();
    assert_eq!(s["peer_id"], handle.peer_id().to_string());

    // Accepted: a browser page from the listed origin, without a token.
    let browser = WsClientBuilder::default()
        .set_headers(headers(&[("origin", ALLOWED_ORIGIN)]))
        .build(format!("ws://{addr}"))
        .await
        .unwrap();
    let _: Value = browser.request("status", rpc_params![]).await.unwrap();

    // Still refused: a browser origin that is not listed, over WebSocket and HTTP.
    assert!(
        WsClientBuilder::default()
            .set_headers(headers(&[("origin", "https://evil.example")]))
            .build(format!("ws://{addr}"))
            .await
            .is_err()
    );
    let foreign = HttpClientBuilder::default()
        .set_headers(headers(&[("origin", "https://evil.example")]))
        .build(format!("http://{addr}"))
        .unwrap();
    assert!(foreign.request::<Value, _>("status", rpc_params![]).await.is_err());

    drop((ws, browser));
    tokio::time::timeout(Duration::from_secs(5), rpc.stop()).await.unwrap();
    let _ = stop_tx.send(());
    tokio::time::timeout(p2p_market_discovery::SHUTDOWN_GRACE + Duration::from_secs(3), server)
        .await
        .expect("gRPC server did not stop")
        .unwrap()
        .unwrap();
    node.shutdown().await.unwrap();
}
