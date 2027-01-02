//! query-api binary: shared bootstrap, bind the HTTP listener, serve via `query_api::serve`.

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let env = service_runtime::env_map();

    // Logging always; OTLP metrics only when LOOM_OTLP_ENDPOINT is set. Held for
    // the whole of `main` so its Drop performs the bounded final flush — which is
    // what covers the migrate-and-exit early return below.
    let _observability = service_runtime::init_observability(
        &service_runtime::ObservabilityConfig::from_map(&env, "loom-query-api")?,
    );

    // Registered immediately after the env snapshot, before `bootstrap` (config
    // → migrate-and-exit gate → pool → control plane → auth) does any slow
    // work — a SIGTERM arriving during that window is caught here instead of
    // hitting the kernel default and killing the process outright. SIGTERM is
    // what container runtimes send; SIGINT covers an interactive `^C`.
    // `run_bounded` (below) later stops a wedged request from holding the
    // process past the grace period.
    //
    // `with_delay` wires in `LOOM_SHUTDOWN_DELAY_MS`: readiness flips to 503 at
    // `shutdown.signalled()` — the signal itself — while the HTTP listener stays
    // open and serving until `shutdown.draining()`, signal + delay, so kube-proxy
    // and the gateway have that window to stop routing here before the listener
    // closes. `run_bounded`'s own give-up deadline now spans signal + delay + the
    // drain bound, so the pre-drain wait does not eat into the drain budget.
    let shutdown = service_runtime::Shutdown::install(service_runtime::shutdown_timeout(&env)?)
        .with_delay(service_runtime::shutdown_delay(&env)?);

    // `ctx` owns the embedded-PG handle (None here — query-api deploys
    // external), so the keep-alive is structural for the process lifetime.
    let ctx = match service_runtime::bootstrap(&env).await? {
        service_runtime::Boot::Migrated => return Ok(()),
        service_runtime::Boot::Ready(ctx) => ctx,
    };

    let engine_socket = service_runtime::req_var(&env, "LOOM_ENGINE_SOCKET")?;

    let listener = tokio::net::TcpListener::bind(ctx.cfg.bind_addr).await?;

    // Optional admin listener (`LOOM_ADMIN_ADDR`; absent ⇒ not served). Bound
    // here, AFTER the migrate gate above, so the one-shot migrator never binds a
    // port — and eagerly, so an operator who asked for the port gets a hard
    // startup failure rather than a silently-down probe endpoint. The main
    // listener is already bound at this point, so the process is serving as soon
    // as `query_api::serve` starts accepting on it.
    let readiness = loom_lifecycle::Readiness::new();
    if let Some(admin) = loom_lifecycle::admin_addr(&env)? {
        loom_lifecycle::spawn_admin(admin, readiness.clone(), shutdown.signalled()).await?;
    }
    readiness.mark_ready();

    service_runtime::run_bounded(
        &shutdown,
        Box::pin(query_api::serve(
            &ctx.cfg,
            ctx.pg.clone(),
            ctx.auth.clone(),
            engine_socket,
            // query-api carries no sqlx dependency, so the `/readyz` Postgres
            // check is built here, from the pool `bootstrap` already opened.
            // The shutdown check goes first so it heads the 503 body's
            // `failed` array.
            vec![
                service_runtime::shutdown_ready_check(&shutdown),
                service_runtime::pg_ready_check(ctx.pool.clone()),
            ],
            listener,
            // `draining()`, not `signalled()`: the listener must stay open
            // through the pre-drain delay, or axum drops it the instant the
            // signal fires and the delay is pointless (#709).
            shutdown.draining(),
        )),
    )
    .await
}
