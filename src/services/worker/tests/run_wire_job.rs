use control_plane_core::{ControlPlaneError, Job, JobId, RetryPolicy};
use loom_config::WorkerTuning;
use worker::handler::run_wire_job;

fn job(payload: serde_json::Value) -> Job {
    Job {
        id: JobId(uuid::Uuid::nil()),
        kind: "test".into(),
        payload,
        attempts: 1,
        run_at: time::OffsetDateTime::UNIX_EPOCH,
    }
}

#[derive(serde::Deserialize)]
struct P {
    n: i64,
}

#[tokio::test]
async fn bad_payload_abandons() {
    let out = run_wire_job::<P, _, _>(
        job(serde_json::json!({ "wrong": 1 })),
        WorkerTuning::default(),
        "test",
        |_p| async { Ok(()) },
    )
    .await;
    let err = out.expect_err("should fail to parse");
    assert!(matches!(err.policy, RetryPolicy::Abandon));
    assert!(err.error.contains("bad test payload"));
}

// Replaces `rpc_error_retries`: the error type is now ControlPlaneError, and an
// opaque Backend is the "we do not know, so try again" class.
#[tokio::test]
async fn backend_error_retries() {
    let out = run_wire_job::<P, _, _>(
        job(serde_json::json!({ "n": 7 })),
        WorkerTuning::default(),
        "test",
        |p| async move {
            assert_eq!(p.n, 7);
            Err(ControlPlaneError::Backend("boom".into()))
        },
    )
    .await;
    let err = out.expect_err("rpc failed");
    assert!(matches!(err.policy, RetryPolicy::Retry { .. }));
    assert!(err.error.contains("boom"));
    assert!(
        err.error.contains("test"),
        "the job kind names the failure: {}",
        err.error
    );
}

#[tokio::test]
async fn validation_error_abandons() {
    let out = run_wire_job::<P, _, _>(
        job(serde_json::json!({ "n": 1 })),
        WorkerTuning::default(),
        "flush",
        |_p| async {
            Err(ControlPlaneError::Validation(
                "physical schema disagrees: main.widget has Iceberg fields [\"id\"]".into(),
            ))
        },
    )
    .await;
    let err = out.expect_err("rpc refused");
    assert!(
        matches!(err.policy, RetryPolicy::Abandon),
        "policy was {:?}",
        err.policy
    );
    assert!(err.error.contains("physical schema disagrees:"));
    assert!(err.error.contains("flush"));
}

#[tokio::test]
async fn not_found_error_abandons() {
    // An undeclared vector index / type never becomes declared by retrying.
    let out = run_wire_job::<P, _, _>(
        job(serde_json::json!({ "n": 1 })),
        WorkerTuning::default(),
        "build_vector_index",
        |_p| async { Err(ControlPlaneError::NotFound("no index 'v'".into())) },
    )
    .await;
    let err = out.expect_err("rpc refused");
    assert!(
        matches!(err.policy, RetryPolicy::Abandon),
        "policy was {:?}",
        err.policy
    );
}

// A lost CAS IS resolved by trying again — it must not join the terminal classes.
#[tokio::test]
async fn conflict_error_retries() {
    let out = run_wire_job::<P, _, _>(
        job(serde_json::json!({ "n": 1 })),
        WorkerTuning::default(),
        "flush",
        |_p| async { Err(ControlPlaneError::Conflict("snapshot CAS lost".into())) },
    )
    .await;
    let err = out.expect_err("rpc failed");
    assert!(
        matches!(err.policy, RetryPolicy::Retry { .. }),
        "policy was {:?}",
        err.policy
    );
}

#[tokio::test]
async fn ok_passes_through() {
    let out = run_wire_job::<P, _, _>(
        job(serde_json::json!({ "n": 1 })),
        WorkerTuning::default(),
        "test",
        |_p| async { Ok(()) },
    )
    .await;
    assert!(out.is_ok());
}
