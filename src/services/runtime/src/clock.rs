//! The time seam for the auth surface.
//!
//! Every wall-clock read in `crate::auth` goes through a [`Clock`] so tests can
//! hold time still instead of racing it. Production uses [`SystemClock`]; the
//! lockout tests use [`TestClock`], whose `advance` makes a lock expire without
//! any real time passing (see issue #675 — a 200 ms lock window lost a race with
//! an argon2id verify under `-j 8`).

use std::sync::{Mutex, PoisonError};

use time::OffsetDateTime;

/// A source of the current instant. The only thing `crate::auth` knows about time.
pub trait Clock {
    /// The current instant, in UTC.
    fn now(&self) -> OffsetDateTime;
}

/// The production clock: reads the host's wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::now_utc()
    }
}

/// A test clock frozen at an instant the test moves explicitly.
///
/// Clones share one instant (the interior `Arc`), so the clone a test keeps and
/// the clone stored in `AuthState` are the same clock — `advance` through either
/// is visible to both.
#[derive(Clone, Debug)]
pub struct TestClock {
    now: std::sync::Arc<Mutex<OffsetDateTime>>,
}

impl TestClock {
    /// A clock frozen at `start`.
    #[must_use]
    pub fn new(start: OffsetDateTime) -> Self {
        Self {
            now: std::sync::Arc::new(Mutex::new(start)),
        }
    }

    /// Jump to `t`.
    pub fn set(&self, t: OffsetDateTime) {
        // Poison-tolerant: a panicking test holding the lock must not turn every
        // later read into a second panic (`unwrap`/`expect` are denied in lib code).
        *self.now.lock().unwrap_or_else(PoisonError::into_inner) = t;
    }

    /// Move forward by `d` (accumulates).
    pub fn advance(&self, d: time::Duration) {
        let mut now = self.now.lock().unwrap_or_else(PoisonError::into_inner);
        *now += d;
    }
}

impl Clock for TestClock {
    fn now(&self) -> OffsetDateTime {
        *self.now.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
