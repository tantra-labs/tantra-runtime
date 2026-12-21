//! Global halts raised by the live pipeline.

use chrono::{DateTime, Utc};
use tantra_risk::{GlobalState, SharedRiskEngine};

/// Prefix of the halts the supervisor raises and may lift itself once its actors recover.
pub(crate) const SUPERVISOR_HALT_PREFIX: &str = "supervisor: ";

/// Halt trading until an operator resumes it.
///
/// A halt already in force is kept, except one the supervisor would lift by itself: that one is
/// replaced, or trading would resume while this problem persists.
pub(crate) fn halt_until_operator(risk: &SharedRiskEngine, reason: String, now: DateTime<Utc>) {
    risk.with(|e| {
        let keep = matches!(
            e.global_state(),
            GlobalState::Halted { reason, .. } if !reason.starts_with(SUPERVISOR_HALT_PREFIX)
        );
        if !keep {
            tracing::error!(%reason, "halting trading");
            e.halt_global(reason, now);
        }
    });
}
