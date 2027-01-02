//! This is the inverse of `engine/src/service.rs::status` for the five
//! `EngineControl` RPCs a queue job drives; without it every deterministic
//! refusal reaches the worker as an opaque `Backend` and retries forever
//! (#704).

use control_plane_core::ControlPlaneError;
use engine_wire::client::maintenance_status;
use tonic::Status;

#[test]
fn invalid_argument_maps_to_validation() {
    let e = maintenance_status(Status::invalid_argument(
        "physical schema disagrees: main.widget has Iceberg fields [\"id\"], this write expects [\"id\", \"val\"]",
    ));
    assert!(
        matches!(e, ControlPlaneError::Validation(m) if m.contains("physical schema disagrees:")),
    );
}

#[test]
fn not_found_maps_to_not_found() {
    let e = maintenance_status(Status::not_found("no vector index 'v' on main.widget"));
    assert!(
        matches!(e, ControlPlaneError::NotFound(m) if m == "no vector index 'v' on main.widget")
    );
}

#[test]
fn aborted_maps_to_conflict() {
    let e = maintenance_status(Status::aborted("snapshot CAS lost"));
    assert!(matches!(e, ControlPlaneError::Conflict(m) if m == "snapshot CAS lost"));
}

#[test]
fn other_codes_map_to_backend() {
    let e = maintenance_status(Status::internal("boom"));
    assert!(matches!(e, ControlPlaneError::Backend(_)));
}

// The whole reason this is a sibling of `cp_status` rather than a reuse of it:
// these RPCs are not governance reads, so the fall-through must not claim they are.
#[test]
fn the_backend_message_does_not_claim_a_governance_rpc() {
    let e = maintenance_status(Status::internal("boom"));
    let msg = e.to_string();
    assert!(!msg.contains("governance"), "unexpected wording: {msg}");
    assert!(
        msg.contains("boom"),
        "the engine's message must survive: {msg}"
    );
}
