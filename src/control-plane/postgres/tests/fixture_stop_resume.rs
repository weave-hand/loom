//! `PgFixture::stop`/`resume`: a cluster-level fixture can be taken down
//! mid-test and brought back, which is what the /readyz acceptance needs.

use control_plane_postgres::fixture::PgFixture;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_breaks_connections_and_resume_restores_them() {
    let mut fx = PgFixture::start();
    let pool = fx.pool_for("postgres").await;
    let one: i32 = sqlx::query_scalar("select 1")
        .fetch_one(&pool)
        .await
        .expect("live cluster answers");
    assert_eq!(one, 1);

    fx.stop();
    let err = sqlx::query_scalar::<_, i32>("select 1")
        .fetch_one(&pool)
        .await;
    assert!(err.is_err(), "a stopped cluster must not answer: {err:?}");

    fx.resume();
    let one: i32 = sqlx::query_scalar("select 1")
        .fetch_one(&pool)
        .await
        .expect("resumed cluster answers again");
    assert_eq!(one, 1);
}
