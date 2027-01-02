use control_plane_postgres::fixture::PgFixture;

#[tokio::test]
async fn postgres_passes_acl_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl_contract(&cp).await;
}

#[tokio::test]
async fn postgres_passes_acl_subjects_roles_grants_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl::subjects_roles_grants_contract(&cp).await;
}

#[tokio::test]
async fn postgres_passes_acl_policies_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl::policies_contract(&cp).await;
}

#[tokio::test]
async fn postgres_passes_acl_list_policies_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl::list_policies_contract(&cp).await;
}

#[tokio::test]
async fn postgres_passes_acl_deny_override_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl::deny_override_contract(&cp).await;
}

#[tokio::test]
async fn postgres_passes_acl_set_policy_validation_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl::set_policy_validation_contract(&cp).await;
}

#[tokio::test]
async fn postgres_passes_acl_inheritance_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl::inheritance_contract(&cp).await;
}

#[tokio::test]
async fn postgres_passes_acl_grants_and_roles_of_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl::grants_and_roles_of_contract(&cp).await;
}

#[tokio::test]
async fn postgres_passes_acl_unassign_contract() {
    let fixture = PgFixture::shared();
    let cp = fixture.fresh_control_plane().await;
    control_plane_testkit::acl::unassign_contract(&cp).await;
}
