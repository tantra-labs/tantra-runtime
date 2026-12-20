//! Chat scope guards (docs/gaps/0043 items 8-9): caller/workspace ids containing `/` are refused
//! (they would alias another caller's scope name) and a session binding is released by its guard
//! even when the owning future is dropped without reaching its explicit cleanup.

use std::sync::Arc;
use std::time::Duration;

use tantra_agent_core::SessionId;
use tantra_runtime_api_rest::{DEFAULT_USER_ID, SessionCallers, chat_scope_error};

#[test]
fn a_slash_in_the_caller_or_workspace_is_refused() {
    assert!(chat_scope_error("alice", Some("main")).is_none());
    assert!(chat_scope_error("alice", None).is_none());
    assert!(chat_scope_error(DEFAULT_USER_ID, Some("alice/x")).is_some());
    assert!(chat_scope_error("alice/x", Some("main")).is_some());
    assert!(chat_scope_error("alice/x", None).is_some());
}

#[tokio::test]
async fn a_dropped_binding_guard_releases_the_session() {
    let callers = Arc::new(SessionCallers::new());
    let session = SessionId::new();
    assert!(callers.register(session, "alice").await);
    let guard = callers.guard(session);
    assert_eq!(callers.caller_of(session).await.as_deref(), Some("alice"));
    drop(guard);
    for _ in 0..100 {
        if callers.caller_of(session).await.is_none() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("binding was not released after the guard was dropped");
}
