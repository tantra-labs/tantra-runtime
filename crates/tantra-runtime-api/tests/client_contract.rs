//! Contract tests: the client's routes exist (and are not deprecated) in the checked-in
//! OpenAPI artifact, and the generated `client_ops` catalog matches its SHA-256 digest.

use sha2::{Digest, Sha256};
use tantra_runtime_api::client::{ClientError, ROUTES, RuntimeClient};
use tantra_runtime_api::client_ops::{OPENAPI_SHA256, OPERATIONS};

const OPENAPI_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../tantra-runtime-server/schema/openapi.v2.json"
);

#[test]
fn client_ops_digest_and_routes_match_openapi() {
    let bytes = std::fs::read(OPENAPI_PATH).expect("read openapi.v2.json");
    let digest = format!("{:x}", Sha256::digest(&bytes));
    assert_eq!(
        digest, OPENAPI_SHA256,
        "client_ops.rs OPENAPI_SHA256 drifted from openapi.v2.json"
    );

    for (method, route) in ROUTES {
        assert!(
            OPERATIONS
                .iter()
                .any(|op| op.method == *method && op.path == *route),
            "{method} {route} missing from client_ops::OPERATIONS"
        );
    }
}

#[test]
fn routes_exist_in_openapi_and_are_not_deprecated() {
    let text = std::fs::read_to_string(OPENAPI_PATH).expect("read openapi.v2.json");
    let doc: serde_json::Value = serde_json::from_str(&text).expect("parse openapi.v2.json");
    for (method, route) in ROUTES {
        let op = &doc["paths"][*route][method.to_lowercase()];
        assert!(
            op.is_object(),
            "{method} {route} missing from openapi.v2.json"
        );
        assert_ne!(
            op["deprecated"].as_bool(),
            Some(true),
            "{method} {route} is deprecated"
        );
    }
}

#[test]
fn debug_redacts_token() {
    let c = RuntimeClient::new("http://127.0.0.1:1", Some("s3cret".into())).expect("client");
    let d = format!("{c:?}");
    assert!(d.contains("[REDACTED]") && !d.contains("s3cret"));
}

#[test]
fn ws_urls_and_invalid_base() {
    let c = RuntimeClient::new("https://h:9/", None).expect("client");
    assert_eq!(c.acp_ws_url(), "wss://h:9/api/v2/acp");
    assert_eq!(c.stream_ws_url(), "wss://h:9/api/v2/stream");
    assert!(matches!(
        RuntimeClient::new("ftp://x", None),
        Err(ClientError::InvalidBase(_))
    ));
}
