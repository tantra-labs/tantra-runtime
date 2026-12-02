//! Live router envelope parsing test for `tantra_runtime_api::client::RuntimeClient`.

use tantra_runtime_api::ScreenerQuery;
use tantra_runtime_api::client::{ClientError, RuntimeClient};

#[tokio::test]
async fn live_router_envelope_parsing() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let app = tantra_runtime_api_rest::api_router();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = RuntimeClient::new(&format!("http://{addr}"), None).expect("client");
    client.health().await.expect("health ok");
    match client.screener_scans(&ScreenerQuery::default()).await {
        Ok(_) | Err(ClientError::Http { code: Some(_), .. }) => {}
        other => panic!("unexpected screener result: {other:?}"),
    }
}
