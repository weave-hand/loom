//! The `Clock` seam: `SystemClock` tracks wall time, `TestClock` is frozen until
//! a test moves it, and clones of a `TestClock` share one instant (so the clock
//! a test holds and the clock inside `AuthState` are the same clock).
use service_runtime::{Clock, SystemClock, TestClock};
use time::OffsetDateTime;

/// A fixed, readable instant: 2023-11-14T22:13:20Z.
fn t0() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()
}

#[test]
fn system_clock_tracks_wall_time() {
    let before = OffsetDateTime::now_utc();
    let seen = SystemClock.now();
    let after = OffsetDateTime::now_utc();
    assert!(
        seen >= before && seen <= after,
        "SystemClock::now must sit inside the wall-clock window it was taken in"
    );
}

#[test]
fn clock_is_frozen_while_real_time_passes() {
    let clock = TestClock::new(t0());
    assert_eq!(clock.now(), t0());
    // Burn real wall-clock time; the injected clock must not move. A busy wait,
    // not a tokio sleep — this is a plain `#[test]` with no runtime.
    let spin_until = std::time::Instant::now() + std::time::Duration::from_millis(20);
    while std::time::Instant::now() < spin_until {
        std::hint::spin_loop();
    }
    assert_eq!(
        clock.now(),
        t0(),
        "20ms of real time elapsed and the frozen clock did not move — this is the \
         property that makes the lockout test deterministic"
    );
}

#[test]
fn advance_moves_the_instant_forward() {
    let clock = TestClock::new(t0());
    clock.advance(time::Duration::hours(1));
    assert_eq!(clock.now(), t0() + time::Duration::hours(1));
    clock.advance(time::Duration::milliseconds(1));
    assert_eq!(
        clock.now(),
        t0() + time::Duration::hours(1) + time::Duration::milliseconds(1),
        "advance accumulates rather than resetting"
    );
}

#[test]
fn set_replaces_the_instant() {
    let clock = TestClock::new(t0());
    clock.set(t0() - time::Duration::days(7));
    assert_eq!(clock.now(), t0() - time::Duration::days(7));
}

#[test]
fn clones_share_one_instant() {
    let clock = TestClock::new(t0());
    let held_by_state = clock.clone();
    clock.advance(time::Duration::hours(2));
    assert_eq!(
        held_by_state.now(),
        t0() + time::Duration::hours(2),
        "a clone must observe advances made through the original, or AuthState would \
         hold a clock the test cannot move"
    );
}

#[test]
fn clock_is_usable_as_a_trait_object() {
    let clock: std::sync::Arc<dyn Clock + Send + Sync> = std::sync::Arc::new(TestClock::new(t0()));
    assert_eq!(clock.now(), t0(), "this is the shape AuthState stores");
}
