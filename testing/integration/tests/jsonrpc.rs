//! JSON-RPC API (jsonrpsee): cookie in a header or in the `token` query parameter, the origin
//! check, a maker publishing an externally signed `MakerOnline` and a taker following events and
//! reading the list of online makers, over WebSocket and HTTP.

use std::time::Duration;

use discovery_integration_tests::{free_port, sign_like_python};
use discovery_node::{Config, Node};
use http::{HeaderMap, HeaderValue};
use jsonrpsee::core::ClientError;
use jsonrpsee::core::client::{ClientT, Subscription, SubscriptionClientT};
use jsonrpsee::core::params::ObjectParams;
use jsonrpsee::http_client::HttpClientBuilder;
use jsonrpsee::rpc_params;
use jsonrpsee::ws_client::WsClientBuilder;
use p2p_market_discovery::jsonrpc::{JsonRpcServer, codes};
use serde_json::Value;

const ALLOWED_ORIGIN: &str = "http://localhost:5173";

fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
    let mut h = HeaderMap::new();
    for (k, v) in pairs {
        h.insert(*k, HeaderValue::from_str(v).unwrap());
    }
    h
}

fn params(pairs: &[(&str, &str)]) -> ObjectParams {
    let mut p = ObjectParams::new();
    for (k, v) in pairs {
        p.insert(k, v).unwrap();
    }
    p
}

fn call_code(e: ClientError) -> i32 {
    match e {
        ClientError::Call(err) => err.code(),
        other => panic!("expected a JSON-RPC error, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jsonrpc_api_roundtrip() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let port_a = free_port();
    let cfg_a = Config::clearnet_for_tests(dir_a.path(), format!("127.0.0.1:{port_a}").parse().unwrap());
    let (node_a, handle_a) = Node::start(cfg_a).await.unwrap();
    let mut cfg_b = Config::clearnet_for_tests(dir_b.path(), format!("127.0.0.1:{}", free_port()).parse().unwrap());
    cfg_b.bootstrap.peers = vec![format!("/ip4/127.0.0.1/tcp/{port_a}/p2p/{}", handle_a.peer_id())];
    let (node_b, handle_b) = Node::start(cfg_b).await.unwrap();

    let cookie = p2p_market_discovery::write_cookie(dir_a.path()).unwrap();
    let server =
        JsonRpcServer::start(handle_a.clone(), "127.0.0.1:0".parse().unwrap(), Some(cookie.clone()), vec![ALLOWED_ORIGIN.into()])
            .await
            .unwrap();
    let addr = server.local_addr();
    let ws_url = format!("ws://{addr}");
    let http_url = format!("http://{addr}");

    // Refused: no cookie, wrong cookie, a browser origin that is not listed.
    assert!(WsClientBuilder::default().build(&ws_url).await.is_err());
    assert!(WsClientBuilder::default().set_headers(headers(&[("authorization", "nope")])).build(&ws_url).await.is_err());
    let foreign = HttpClientBuilder::default()
        .set_headers(headers(&[("authorization", &cookie), ("origin", "https://evil.example")]))
        .build(&http_url)
        .unwrap();
    assert!(foreign.request::<Value, _>("status", rpc_params![]).await.is_err());

    // Accepted: cookie in the token query parameter from a listed origin (what a browser does).
    let browser = WsClientBuilder::default()
        .set_headers(headers(&[("origin", ALLOWED_ORIGIN)]))
        .build(format!("{ws_url}/?token={cookie}"))
        .await
        .unwrap();
    let contact: Value = browser.request("contactAddresses", rpc_params![]).await.unwrap();
    assert!(contact["addresses"].is_array());

    // Taker and maker: cookie in the authorization header.
    let client = WsClientBuilder::default().set_headers(headers(&[("authorization", &cookie)])).build(&ws_url).await.unwrap();
    let mut meshed = false;
    for _ in 0..200 {
        let s: Value = client.request("status", rpc_params![]).await.unwrap();
        if s["mesh"]["mesh_peers"].as_u64() >= Some(1) {
            meshed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(meshed);

    let mut events: Subscription<Value> =
        client.subscribe("subscribeEvents", params(&[("from_asset", "KAS")]), "unsubscribeEvents").await.unwrap();
    let (envelope, maker_hex) = sign_like_python(&[0x31; 32], handle_b.now_ms());
    let published: Value = client.request("publishSigned", params(&[("envelope_hex", &hex::encode(&envelope))])).await.unwrap();
    assert_eq!(published, serde_json::json!({}));

    let added = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = events.next().await.unwrap().unwrap();
            if ev["kind"] == "maker_online" {
                return ev;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(added["maker"]["maker_pubkey_hex"], maker_hex.as_str());
    assert_eq!(added["maker"]["key_type"], "SECP256K1_SCHNORR");
    assert_eq!(added["maker"]["swap_endpoint"], "swap.example.com");
    assert_eq!(added["maker"]["directions"][0], serde_json::json!({"from_asset": "KAS", "to_asset": "BTC"}));
    assert_eq!(added["maker"]["trust_proofs"], serde_json::json!([]));

    let all: Value = client.request("onlineMakers", rpc_params![]).await.unwrap();
    assert_eq!(all["makers"].as_array().unwrap().len(), 1);
    let ln: Value = client.request("onlineMakers", params(&[("from_asset", "LN"), ("to_asset", "KAS")])).await.unwrap();
    assert_eq!(ln["makers"].as_array().unwrap().len(), 1);
    let none: Value = client.request("onlineMakers", params(&[("from_asset", "BTC"), ("to_asset", "KAS")])).await.unwrap();
    assert!(none["makers"].as_array().unwrap().is_empty());

    // Plain HTTP works for calls (not for the subscription).
    let http = HttpClientBuilder::default().set_headers(headers(&[("authorization", &cookie)])).build(&http_url).unwrap();
    let m: Value = http.request("metrics", rpc_params![]).await.unwrap();
    assert!(m["openmetrics"].as_str().unwrap().contains("market_discovery_published_total{result=\"ok\"} 1"));

    // Errors carry JSON-RPC codes.
    let e = client.request::<Value, _>("publishSigned", params(&[("envelope_hex", "zz")])).await.unwrap_err();
    assert_eq!(call_code(e), codes::INVALID_PARAMS);
    let e = client.request::<Value, _>("publishSigned", params(&[("envelope_hex", "010203")])).await.unwrap_err();
    assert_eq!(call_code(e), codes::INVALID_PARAMS);
    let mut bad = ObjectParams::new();
    bad.insert("from_asset", 5).unwrap();
    let e = client.request::<Value, _>("onlineMakers", bad).await.unwrap_err();
    assert_eq!(call_code(e), codes::INVALID_PARAMS);
    // The market-era methods are gone.
    let e = client.request::<Value, _>("noSuchMethod", rpc_params![]).await.unwrap_err();
    assert_eq!(call_code(e), -32601);

    // Stopping closes open connections, the subscription included.
    tokio::time::timeout(Duration::from_secs(5), server.stop()).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(5), events.next()).await.unwrap().is_none_or(|r| r.is_err()));

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
}
