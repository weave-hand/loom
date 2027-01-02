//! engine binary: shared bootstrap, bind the UDS from the env snapshot, serve
//! via `engine::run`.
use tokio::net::UnixListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let env = service_runtime::env_map();

    // Without a subscriber every tracing event this process emits — including the
    // drain-timeout ERROR below — is silently discarded. Also installs the OTLP
    // metrics pipeline when LOOM_OTLP_ENDPOINT is set; held for the whole of
    // `main` so its Drop performs the bounded final flush.
    let _observability = service_runtime::init_observability(
        &service_runtime::ObservabilityConfig::from_map(&env, "loom-engine")?,
    );

    // Registered immediately after the env snapshot, before `bootstrap` and the
    // `UnixListener::bind` below do any slow/blocking work — a SIGTERM arriving
    // during that window is caught here instead of hitting the kernel default
    // and killing the process outright. SIGTERM is what container runtimes
    // send; SIGINT covers an interactive `^C`. `run_bounded` (below) later
    // stops a wedged RPC from holding the process past the termination grace
    // period.
    let shutdown = service_runtime::Shutdown::install(service_runtime::shutdown_timeout(&env)?);

    let ctx = match service_runtime::bootstrap(&env).await? {
        service_runtime::Boot::Migrated => return Ok(()),
        service_runtime::Boot::Ready(ctx) => ctx,
    };

    let socket_path = service_runtime::req_var(&env, "LOOM_ENGINE_SOCKET")?;
    drop(std::fs::remove_file(&socket_path)); // remove stale socket (missing is fine)
    let listener = UnixListener::bind(&socket_path)?;
    let tuning = engine::EngineTuning::from_map(&env)?;

    // Optional admin listener (`LOOM_ADMIN_ADDR`; absent ⇒ not served). Bound
    // here, AFTER the migrate gate above, so the one-shot migrator never binds a
    // port — and eagerly, so an operator who asked for the port gets a hard
    // startup failure rather than a silently-down probe endpoint. This is the
    // engine's ONLY HTTP surface: it serves Flight over a UDS, so before this it
    // could not be probed at all.
    //
    // Readiness is driven by `engine::run`'s own `ready` signal, which fires once
    // the UDS is bound and the serve loop is starting — a truer answer than
    // "main got this far", and it puts the previously-discarded receiver to work.
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let readiness = loom_lifecycle::Readiness::new();
    if let Some(admin) = loom_lifecycle::admin_addr(&env)? {
        loom_lifecycle::spawn_admin(admin, readiness.clone(), shutdown.signalled()).await?;
    }
    drop(tokio::spawn(async move {
        if ready_rx.await.is_ok() {
            readiness.mark_ready();
        }
    }));

    service_runtime::run_bounded(
        &shutdown,
        Box::pin(engine::run(
            listener,
            &ctx.cfg,
            ctx.pool.clone(),
            tuning,
            ready_tx,
            shutdown.signalled(),
        )),
    )
    .await
}
