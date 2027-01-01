//! Stored approval rows that predate typed `tif` still decode (tantra-runtime gap 0080).

use chrono::Utc;
use tantra_runtime_persistence::{ApprovalStatus, StoredApproval};
use tantra_runtime_server::approvals::validate_stored;

fn row(request_json: &str) -> StoredApproval {
    StoredApproval {
        queue_id: "q1".into(),
        owner: "o".into(),
        request_json: request_json.into(),
        status: ApprovalStatus::Pending,
        queued_at: Utc::now(),
        decided_at: None,
    }
}

#[test]
fn legacy_unknown_tif_still_decodes() {
    let json = r#"{"request":{"side":"buy","order_type":"market","qty":"1","tif":"fok"},"close_only":false}"#;
    assert!(validate_stored(&row(json)).is_ok());
}

#[test]
fn genuinely_corrupt_rows_are_still_refused() {
    let json = r#"{"request":{"side":"hold","qty":"1"},"close_only":false}"#;
    assert!(validate_stored(&row(json)).is_err());
}
