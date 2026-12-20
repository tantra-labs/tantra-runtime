//! The `Caller` extractor: the user a request acts for.
//!
//! Auth on: the validated bearer token's `token_id`. Auth off: [`DEFAULT_USER_ID`]. Auth on but
//! no token (the middleware let the request through some other way): 401, never the default
//! user. Both `/profile` and `/portfolio` scope their per-user documents by this value, so they
//! share this extractor rather than each resolving the owner their own way (ADR 0032 §1).

use axum::extract::FromRequestParts;
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::Response;
use tantra_runtime_api::{ErrorCode, ErrorDetail};

use crate::auth::{AuthEnforced, TokenInfo};
use crate::market::failure;
use tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID;

/// The user a request acts for, resolved from the auth middleware's output.
///
/// Auth on: the validated token's `token_id`. Auth off: [`DEFAULT_USER_ID`]. Auth on but no
/// token: 401.
pub struct Caller(pub(crate) String);

#[axum::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for Caller {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> std::result::Result<Self, Response> {
        if let Some(token) = parts.extensions.get::<TokenInfo>() {
            return Ok(Self(token.token_id.clone()));
        }
        if parts.extensions.get::<AuthEnforced>().is_some() {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                ErrorDetail::new(ErrorCode::Unauthorized, "a valid bearer token is required"),
            ));
        }
        Ok(Self(DEFAULT_USER_ID.to_owned()))
    }
}

/// Scope name that lifts per-caller run isolation (gap 0018).
pub(crate) const ADMIN_SCOPE: &str = "admin";

/// Whose runs a request may see: its own, or every run when the token carries `admin`.
#[derive(Clone, Debug)]
pub struct RunAccess {
    pub(crate) owner: String,
    pub(crate) admin: bool,
}

impl RunAccess {
    /// Access for a plain (non-admin) caller.
    pub(crate) fn owner(owner: impl Into<String>) -> Self {
        Self {
            owner: owner.into(),
            admin: false,
        }
    }

    /// True when the run belongs to this caller, or the caller is an admin.
    pub(crate) fn can_see(&self, manifest: &tantra_runtime_api::RunManifest) -> bool {
        self.admin || manifest.owner == self.owner
    }
}

#[axum::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for RunAccess {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &S,
    ) -> std::result::Result<Self, Response> {
        let admin = parts
            .extensions
            .get::<TokenInfo>()
            .is_some_and(|t| t.scopes.iter().any(|s| s == ADMIN_SCOPE));
        let Caller(owner) = Caller::from_request_parts(parts, state).await?;
        Ok(Self { owner, admin })
    }
}
