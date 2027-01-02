#[tokio::test]
async fn memory_passes_ontology_contract() {
    let cp = control_plane_memory::MemoryControlPlane::new(std::time::Duration::from_millis(300));
    control_plane_testkit::ontology_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_ontology_types_and_versioning_contract() {
    let cp = control_plane_memory::MemoryControlPlane::new(std::time::Duration::from_millis(300));
    control_plane_testkit::ontology::types_and_versioning_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_ontology_constraints_and_derived_contract() {
    let cp = control_plane_memory::MemoryControlPlane::new(std::time::Duration::from_millis(300));
    control_plane_testkit::ontology::constraints_and_derived_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_ontology_links_contract() {
    let cp = control_plane_memory::MemoryControlPlane::new(std::time::Duration::from_millis(300));
    control_plane_testkit::ontology::links_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_ontology_actions_contract() {
    let cp = control_plane_memory::MemoryControlPlane::new(std::time::Duration::from_millis(300));
    control_plane_testkit::ontology::actions_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_ontology_action_downstream_contract() {
    let cp = control_plane_memory::MemoryControlPlane::new(std::time::Duration::from_millis(300));
    control_plane_testkit::ontology::action_downstream_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_ontology_vector_indexes_contract() {
    let cp = control_plane_memory::MemoryControlPlane::new(std::time::Duration::from_millis(300));
    control_plane_testkit::ontology::vector_indexes_contract(&cp).await;
}

#[tokio::test]
async fn memory_passes_ontology_descriptions_contract() {
    let cp = control_plane_memory::MemoryControlPlane::new(std::time::Duration::from_millis(300));
    control_plane_testkit::ontology::descriptions_contract(&cp).await;
}
