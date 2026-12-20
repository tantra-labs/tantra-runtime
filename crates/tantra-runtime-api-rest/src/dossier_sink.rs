//! `DossierSinkPort` for `publish_research_dossier` (tantra-agent gap 0023; runtime plan 0014 B3,
//! gap 0041). A dossier is stored for the caller bound to the publishing chat or MCP session
//! (`SessionCallers`), through the same receipt checks as `POST /research/dossiers`. A publish
//! with no session, or with a session bound to no caller, is refused.

use std::sync::{Arc, OnceLock, Weak};

use tantra_agent_core::{DossierSinkError, DossierSinkPort, PublishedDossier, SessionId};
use tantra_research::{DossierId, ResearchDossier};
use tantra_runtime_persistence::dossiers::DossierError;

use crate::AppState;
use crate::dossiers::{ReceiptRejection, StoreDossierError, rejection_message, store_dossier};
use tantra_runtime_engine::exec::chat_portfolio::SessionCallers;

const GAP_REF: &str = "tantra-runtime/docs/gaps/0041";

/// Stores published dossiers in the runtime's caller-scoped dossier store.
pub struct RuntimeDossierSink {
    state: Arc<OnceLock<Weak<AppState>>>,
    callers: Arc<SessionCallers>,
}

impl RuntimeDossierSink {
    /// A sink over a late-bound state cell.
    pub fn new(state: Arc<OnceLock<Weak<AppState>>>, callers: Arc<SessionCallers>) -> Self {
        Self { state, callers }
    }

    /// A sink bound to `state` immediately.
    pub fn for_state(state: &Arc<AppState>, callers: Arc<SessionCallers>) -> Self {
        let cell = Arc::new(OnceLock::new());
        let _ = cell.set(Arc::downgrade(state));
        Self::new(cell, callers)
    }

    async fn owner(&self, session: Option<SessionId>) -> Result<String, DossierSinkError> {
        let msg = "dossier publishing needs a chat or MCP session bound to a caller";
        let Some(session) = session else {
            return Err(DossierSinkError::Invalid(msg.to_owned()));
        };
        self.callers
            .caller_of(session)
            .await
            .ok_or_else(|| DossierSinkError::Invalid(msg.to_owned()))
    }

    fn state(&self) -> Result<Arc<AppState>, DossierSinkError> {
        self.state
            .get()
            .and_then(Weak::upgrade)
            .ok_or(DossierSinkError::Unavailable {
                capability: "runtime_state",
                gap_ref: GAP_REF,
            })
    }
}

fn no_store() -> DossierSinkError {
    DossierSinkError::Unavailable {
        capability: "research_dossier_store",
        gap_ref: GAP_REF,
    }
}

#[async_trait::async_trait]
impl DossierSinkPort for RuntimeDossierSink {
    async fn publish_dossier(
        &self,
        session: Option<SessionId>,
        dossier: ResearchDossier,
    ) -> Result<PublishedDossier, DossierSinkError> {
        let owner = self.owner(session).await?;
        let state = self.state()?;
        match store_dossier(&state, &owner, dossier).await {
            Ok(stored) => Ok(PublishedDossier {
                dossier_id: stored.dossier.dossier_id(),
                claimed_status: stored.dossier.receipt().status(),
                effective_status: stored.check.status,
                checked: stored.check.checked,
                unverifiable: stored.check.unverifiable,
            }),
            Err(StoreDossierError::NoStore) => Err(no_store()),
            Err(StoreDossierError::Rejected(r @ ReceiptRejection::VerificationFailed)) => {
                Err(DossierSinkError::Storage(rejection_message(&r)))
            }
            Err(StoreDossierError::Rejected(r)) => {
                Err(DossierSinkError::UnbackedClaim(rejection_message(&r)))
            }
            Err(StoreDossierError::Store(
                e @ (DossierError::TooLarge { .. }
                | DossierError::AlreadyExists(_)
                | DossierError::LimitReached { .. }
                | DossierError::InvalidUserId),
            )) => Err(DossierSinkError::Invalid(e.to_string())),
            Err(StoreDossierError::Store(e)) => Err(DossierSinkError::Storage(e.to_string())),
            Err(StoreDossierError::Serialize) => Err(DossierSinkError::Storage(
                "dossier serialization failed".into(),
            )),
        }
    }

    async fn get_dossier(
        &self,
        session: Option<SessionId>,
        dossier_id: DossierId,
    ) -> Result<ResearchDossier, DossierSinkError> {
        let owner = self.owner(session).await?;
        let state = self.state()?;
        let Some(store) = state.dossiers.clone() else {
            return Err(no_store());
        };
        match store.get(&owner, dossier_id).await {
            Ok(Some(s)) => Ok(s.dossier),
            Ok(None) => Err(DossierSinkError::NotFound(format!(
                "dossier {dossier_id} not found"
            ))),
            Err(e) => Err(DossierSinkError::Storage(e.to_string())),
        }
    }
}
