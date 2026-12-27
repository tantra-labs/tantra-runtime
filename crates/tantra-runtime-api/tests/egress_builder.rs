//! Tests for `RuntimeClient::with_egress`, `BlockingRuntimeClient::with_egress`, and
//! `get_session_status` (Step 7 Phase E client hooks).

use std::net::{IpAddr, Ipv4Addr};

use axum::{Json, Router, routing::get};
use serde_json::json;
use tantra_core::{EgressConfig, SecretString};
use tantra_runtime_api::SessionStatusDto;
use tantra_runtime_api::client::{BlockingRuntimeClient, ClientError, RuntimeClient};

#[tokio::test]
async fn async_with_egress_loopback_and_session_status() {
    let app = Router::new().route(
        "/api/v2/session",
        get(|| async {
            Json(json!({
                "status": "ok",
                "data": SessionStatusDto {
                    active: true,
                    holder: Some("node-1".to_string()),
                    epoch: Some(7),
                    state: "active".to_string(),
                    ticker_state: "active".to_string(),
                    egress_ok: true,
                    held_by_other: false,
                }
            }))
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let egress = EgressConfig {
        bind_addr: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        proxy_url: None,
        no_proxy: vec!["127.0.0.1".to_string()],
    };
    let client =
        RuntimeClient::with_egress(&format!("http://{addr}"), None, &egress).expect("client");
    let status = client.get_session_status().await.expect("session status");
    assert!(status.active);
    assert_eq!(status.epoch, Some(7));
    assert_eq!(status.state, "active");
    assert!(status.egress_ok);
}

#[test]
fn invalid_egress_config_is_rejected() {
    let bad_scheme = EgressConfig {
        bind_addr: None,
        proxy_url: Some(SecretString::new("ftp://proxy.internal:8080")),
        no_proxy: Vec::new(),
    };
    assert!(matches!(
        RuntimeClient::with_egress("http://127.0.0.1:1", None, &bad_scheme),
        Err(ClientError::InvalidEgress(_))
    ));
    assert!(matches!(
        BlockingRuntimeClient::with_egress("http://127.0.0.1:1", None, &bad_scheme),
        Err(ClientError::InvalidEgress(_))
    ));

    let empty_no_proxy = EgressConfig {
        bind_addr: None,
        proxy_url: None,
        no_proxy: vec!["   ".to_string()],
    };
    assert!(matches!(
        RuntimeClient::with_egress("http://127.0.0.1:1", None, &empty_no_proxy),
        Err(ClientError::InvalidEgress(_))
    ));
    assert!(matches!(
        BlockingRuntimeClient::with_egress("http://127.0.0.1:1", None, &empty_no_proxy),
        Err(ClientError::InvalidEgress(_))
    ));
}

#[test]
fn blocking_with_egress_loopback_and_session_status() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let addr = rt.block_on(async {
        let app = Router::new().route(
            "/api/v2/session",
            get(|| async {
                Json(json!({
                    "status": "ok",
                    "data": SessionStatusDto {
                        active: false,
                        holder: None,
                        epoch: None,
                        state: "inactive".to_string(),
                        ticker_state: "inactive".to_string(),
                        egress_ok: true,
                        held_by_other: false,
                    }
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        addr
    });

    let egress = EgressConfig {
        bind_addr: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        proxy_url: None,
        no_proxy: Vec::new(),
    };
    let base = format!("http://{addr}");
    let status = std::thread::spawn(move || {
        let client = BlockingRuntimeClient::with_egress(&base, None, &egress).expect("client");
        client.get_session_status().expect("session status")
    })
    .join()
    .unwrap();
    assert!(!status.active);
    assert_eq!(status.state, "inactive");
}
