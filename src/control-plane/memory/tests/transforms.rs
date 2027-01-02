use std::time::Duration;

use control_plane_memory::MemoryControlPlane;

#[tokio::test]
async fn memory_passes_transforms_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transforms_def_crud_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms::def_crud_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transforms_schedules_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms::schedules_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transforms_typed_and_cycle_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms::typed_and_cycle_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transforms_runs_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms::runs_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transforms_run_not_found_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms::run_not_found_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transforms_mv_watermark_gc_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms::mv_watermark_gc_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transforms_shared_output_guard_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms::shared_output_guard_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transforms_rebind_cycle_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transforms::rebind_cycle_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transform_run_commit_success_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transform_run_commit_success_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_transform_data_trigger_contract() {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    control_plane_testkit::transform_data_trigger_contract(&cp).await;
}
