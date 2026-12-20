//! Wall-clock port for HTTP handlers (gap 0025): the system clock at the composition root, a
//! fixed clock in tests, so timestamps in journals, alerts and snapshots are deterministic.

use chrono::{DateTime, Utc};

/// Source of the current UTC time.
pub trait WallClock: Send + Sync {
    /// The current instant.
    fn now(&self) -> DateTime<Utc>;
}

/// The operating-system clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemWallClock;

impl WallClock for SystemWallClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// A clock frozen at one instant.
#[derive(Clone, Copy, Debug)]
pub struct FixedWallClock(pub DateTime<Utc>);

impl WallClock for FixedWallClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}
