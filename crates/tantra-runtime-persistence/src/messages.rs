//! Re-export of canonical audit message contracts consumed by the persistence layer.
//!
//! [`RiskBreachEvent`] lives in [`tantra_exec_core::audit`] so both the actor
//! runtime and the persistence layer share a single definition without cyclic
//! crate dependencies.

pub use tantra_exec_core::audit::RiskBreachEvent;
