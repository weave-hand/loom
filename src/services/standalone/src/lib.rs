//! The standalone composite: boot the embedded Postgres once and run engine
//! (tonic/UDS) + ingest (HTTP) + query-api (HTTP) + the queue worker as tasks in
//! one runtime. Without the worker nothing drains the queue, so flush, GC,
//! compaction, transforms and micro-batch MVs would never run.
use std::future::Future;
use std::sync::Arc;

use control_plane_core::ControlPlane;
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

type BoxErr = Box<dyn std::error::Error + Send + Sync>;

/// The three listen addresses the composite binds.
pub struct StandaloneAddrs {
    pub query_api: std::net::SocketAddr,
    pub ingest: std::net::SocketAddr,
    pub engine_socket: String,
}

/// Env-derived tunables the composite passes to its services: the auth TTLs, the
/// engine write-path byte thresholds, and the in-process worker's job config.
/// Parsed once from the main's env snapshot (fail-loud on malformed values) and
/// handed into [`run`]; the composite itself never reads the live environment.
///
/// Not `Copy`/`Eq`: `jobs.write` is a `WriteConfig`, which holds an `f64` and is
/// `Clone`-only.
#[derive(Clone, Debug)]
pub struct StandaloneTuning {
    pub session_ttl: std::time::Duration,
    pub max_ttl: std::time::Duration,
    pub lockout: service_runtime::LockoutPolicy,
    pub engine: engine::EngineTuning,
    /// Worker loop + write-path config for the in-process worker. Composed
    /// defaults < file < env, exactly as `worker-bin` does it.
    pub jobs: datafusion_io::JobConfig,
    /// Compaction size threshold, `LOOM_COMPACT_THRESHOLD_BYTES` (default 128 MiB).
    /// Mirrors `src/services/worker/src/main.rs:53-54`.
    pub compact_threshold_bytes: i64,
}

impl StandaloneTuning {
    /// Parse from the env snapshot. Absent keys take the documented defaults
    /// (24h session TTL, 90-day token cap, 16 MiB inline / 64 MiB flush,
    /// 5s worker poll, 128 MiB compaction threshold).
    pub fn from_map(
        vars: &std::collections::HashMap<String, String>,
    ) -> Result<Self, service_runtime::ConfigError> {
        let mut compact_threshold_bytes: i64 = 128 * 1024 * 1024;
        service_runtime::overlay_opt(
            vars,
            "LOOM_COMPACT_THRESHOLD_BYTES",
            &mut compact_threshold_bytes,
        )?;
        Ok(StandaloneTuning {
            session_ttl: service_runtime::session_ttl(vars)?,
            max_ttl: service_runtime::service_token_max_ttl(vars)?,
            lockout: service_runtime::login_lockout(vars)?,
            engine: engine::EngineTuning::from_map(vars)?,
            jobs: service_runtime::load(vars)?,
            compact_threshold_bytes,
        })
    }
}

/// Boot the composite. Binds all listeners before spawning their serve loops so
/// readiness is race-free; `ready` fires once every listener is bound. On
/// `shutdown` — or as soon as any serve task exits — the servers are all stopped,
/// then the embedded PG is stopped last.
pub async fn run(
    cfg: service_runtime::Config,
    addrs: StandaloneAddrs,
    tuning: StandaloneTuning,
    shutdown: impl Future<Output = ()> + Send + 'static,
    ready: tokio::sync::oneshot::Sender<()>,
) -> Result<(), BoxErr> {
    // Boot embedded PG (a no-op handle in external-DB mode). Owned here so PG is
    // stopped gracefully on EVERY exit of the composite below — clean shutdown,
    // a serve-task error, an engine-before-ready failure, or a startup bind error.
    let (pool, pg_handle) = service_runtime::build_pool_managed(&cfg).await?;
    let mut outcome = serve_composite(cfg, addrs, tuning, shutdown, ready, pool).await;
    stop_pg(pg_handle, &mut outcome).await;
    outcome
}

/// Run the services (engine, ingest, query-api, worker) over an already-booted
/// control-plane `pool` until `shutdown` fires or a serve task exits. PG lifecycle
/// is the caller's concern (see [`run`]); every error path here just returns, and
/// the caller stops PG.
async fn serve_composite(
    cfg: service_runtime::Config,
    addrs: StandaloneAddrs,
    tuning: StandaloneTuning,
    shutdown: impl Future<Output = ()> + Send + 'static,
    ready: tokio::sync::oneshot::Sender<()>,
    pool: sqlx::PgPool,
) -> Result<(), BoxErr> {
    // Shared singletons, built once.
    let pg = Arc::new(service_runtime::control_plane(
        pool.clone(),
        cfg.lock_timeout,
    ));
    let auth = service_runtime::AuthState::new(pg.clone(), tuning.session_ttl, tuning.lockout);
    let max_ttl = tuning.max_ttl;
    // `StandaloneTuning` is no longer `Copy` (it carries a `WriteConfig`), so take
    // the engine's tuning out before the spawn below moves `tuning`.
    // `engine::EngineTuning` IS `Copy`, so this is a copy.
    let engine_tuning = tuning.engine;

    // One shutdown source fanned out to all three servers via a watch channel.
    // The sender stays in this frame so BOTH an external shutdown signal AND the
    // first serve task to exit can fan shutdown out to the others (see the join).
    let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);
    let sub = |rx: tokio::sync::watch::Receiver<bool>| async move {
        let mut rx = rx;
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    };

    // Every serve loop lives in one JoinSet so we can react to whichever exits
    // first — a spontaneous error as well as a clean shutdown — instead of waiting
    // for all of them (a stuck-open `join!` was the error-cascade gap).
    let mut tasks: JoinSet<(&'static str, Result<(), BoxErr>)> = JoinSet::new();

    // Engine first: everything else dials its socket, so it must be serving before
    // they start.
    spawn_engine_awaiting_ready(
        &mut tasks,
        &cfg,
        &pool,
        engine_tuning,
        &addrs.engine_socket,
        sub(sd_rx.clone()),
    )
    .await?;

    // Worker: dials the engine we just brought up, over the same UDS query-api uses.
    spawn_worker(&mut tasks, &cfg, &addrs, &tuning, sub(sd_rx.clone()))?;

    // Bind both HTTP listeners, then spawn their serves into the same set.
    let ingest_listener = tokio::net::TcpListener::bind(addrs.ingest).await?;
    let qapi_listener = tokio::net::TcpListener::bind(addrs.query_api).await?;

    let http = HttpDeps {
        cfg: cfg.clone(),
        cp: pg.clone(),
        auth,
        pool,
        max_ttl,
    };
    spawn_ingest(&mut tasks, &http, ingest_listener, sub(sd_rx.clone()));
    spawn_query_api(
        &mut tasks,
        &http,
        addrs.engine_socket.clone(),
        qapi_listener,
        sub(sd_rx),
    );

    // All listeners are bound and serving: signal composite readiness.
    let _sent = ready.send(());

    // Run until an external shutdown OR the first serve task exits; then fan the
    // shutdown out to whatever is still serving and drain it. First error wins.
    let mut outcome: Result<(), BoxErr> = Ok(());
    tokio::select! {
        () = shutdown => {}
        Some(joined) = tasks.join_next() => record(&mut outcome, joined),
    }
    let _sent = sd_tx.send(true);
    while let Some(joined) = tasks.join_next().await {
        record(&mut outcome, joined);
    }
    outcome
}

/// The singletons the two HTTP spawns need between them: the shared config, the
/// direct control plane over the embedded pool, the auth state, the pool itself,
/// and the service-token TTL cap — consumed only by [`spawn_ingest`]; query-api
/// re-derives its own from env. Grouped into one struct so [`spawn_ingest`] and
/// [`spawn_query_api`] stay inside clippy's argument-count budget.
struct HttpDeps {
    cfg: service_runtime::Config,
    cp: Arc<dyn ControlPlane>,
    auth: service_runtime::AuthState,
    pool: sqlx::PgPool,
    max_ttl: std::time::Duration,
}

/// Spawn `ingest::serve` on its already-bound listener into `tasks`. Split out of
/// [`serve_composite`] alongside [`spawn_query_api`] so that function reads as one
/// `spawn_*` per service (see [`spawn_engine_awaiting_ready`]).
fn spawn_ingest(
    tasks: &mut JoinSet<(&'static str, Result<(), BoxErr>)>,
    http: &HttpDeps,
    listener: tokio::net::TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) {
    let cfg = http.cfg.clone();
    let cp = http.cp.clone();
    let auth = http.auth.clone();
    let pool = http.pool.clone();
    let max_ttl = http.max_ttl;
    // No extra checks and `shutdown` passed through untouched: the composite's
    // drain is deliberately unbounded, and its fan-out already fires on the
    // first task to exit (see `serve_composite`), so there is no routing lag
    // for a pre-drain delay to wait out here.
    tasks.spawn(async move {
        (
            "ingest",
            ingest::serve(
                &cfg,
                pool,
                cp,
                auth,
                max_ttl,
                Vec::new(),
                listener,
                shutdown,
            )
            .await,
        )
    });
}

/// Spawn `query_api::serve` on its already-bound listener into `tasks`, pointed at
/// the engine `socket`. Split out of [`serve_composite`] alongside [`spawn_ingest`].
fn spawn_query_api(
    tasks: &mut JoinSet<(&'static str, Result<(), BoxErr>)>,
    http: &HttpDeps,
    socket: String,
    listener: tokio::net::TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) {
    let cfg = http.cfg.clone();
    let cp = http.cp.clone();
    let auth = http.auth.clone();
    // query-api carries no sqlx dependency, so its `/readyz` Postgres check is
    // built here from the shared pool (a `PgPool` is an Arc'd handle). No
    // shutdown check and `shutdown` passed through untouched: the composite's
    // drain is deliberately unbounded, and its fan-out already fires on the
    // first task to exit (see `serve_composite`), so there is no routing lag
    // for a pre-drain delay to wait out here.
    let checks = vec![service_runtime::pg_ready_check(http.pool.clone())];
    tasks.spawn(async move {
        (
            "query-api",
            query_api::serve(&cfg, cp, auth, socket, checks, listener, shutdown).await,
        )
    });
}

/// Bind the engine's UDS, spawn `engine::run` into `tasks`, and return only once
/// it has signalled ready — every other service dials this socket, so none may
/// start before it is serving. Split out of [`serve_composite`] alongside
/// [`spawn_worker`] so that function reads as one `spawn_*` per service.
///
/// If the engine dies before signalling ready, its real error is surfaced rather
/// than the generic "exited before ready" string. PG lifecycle stays the caller's
/// concern: every error path here just returns.
async fn spawn_engine_awaiting_ready(
    tasks: &mut JoinSet<(&'static str, Result<(), BoxErr>)>,
    cfg: &service_runtime::Config,
    pool: &sqlx::PgPool,
    engine_tuning: engine::EngineTuning,
    socket: &str,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), BoxErr> {
    drop(std::fs::remove_file(socket)); // remove stale socket (missing is fine)
    let listener = tokio::net::UnixListener::bind(socket)?;
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let engine_cfg = cfg.clone();
    let engine_pool = pool.clone();
    tasks.spawn(async move {
        (
            "engine",
            engine::run(
                listener,
                &engine_cfg,
                engine_pool,
                engine_tuning,
                ready_tx,
                shutdown,
            )
            .await,
        )
    });

    if ready_rx.await.is_err() {
        return match tasks.join_next().await {
            Some(Ok((_, Err(e)))) => Err(format!("engine failed before ready: {e}").into()),
            Some(Err(e)) => Err(Box::new(e)),
            Some(Ok((_, Ok(())))) | None => Err("engine exited before signalling ready".into()),
        };
    }
    Ok(())
}

/// Build the in-process worker and spawn it into `tasks`, bridging `shutdown`
/// (the composite's watch-channel fan-out) to the `CancellationToken` the worker
/// loop consumes. Split out of [`serve_composite`], whose job is wiring services
/// together rather than knowing how a worker is assembled.
///
/// The write store comes from `cfg.object_store` — already resolved by
/// `Config::from_map` with its `LOOM_DATA_PATH` fallback — rather than
/// `ObjectStoreConfig::parse_from_env`, which REQUIRES `LOOM_WAREHOUSE_URI`. The
/// deployed `loom` binary's embedded mode sets only `LOOM_DATA_PATH`, so
/// re-parsing the env here would fail on exactly the default single-binary
/// configuration.
fn spawn_worker(
    tasks: &mut JoinSet<(&'static str, Result<(), BoxErr>)>,
    cfg: &service_runtime::Config,
    addrs: &StandaloneAddrs,
    tuning: &StandaloneTuning,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), BoxErr> {
    let rt = worker::runtime::WorkerRuntime {
        socket: addrs.engine_socket.clone(),
        // A fresh id per process: the composite never reads the live environment,
        // so LOOM_WORKER_ID is deliberately not consulted.
        worker_id: uuid::Uuid::new_v4().to_string(),
        lease: cfg.lock_timeout,
        write: Arc::new(service_runtime::build_write_store(&cfg.object_store)?),
        jobs: tuning.jobs.clone(),
        compact_threshold_bytes: tuning.compact_threshold_bytes,
    };

    let cancel = CancellationToken::new();
    let cancel_src = cancel.clone();
    tokio::spawn(async move {
        shutdown.await;
        cancel_src.cancel();
    });

    tasks.spawn(async move {
        (
            "worker",
            worker::runtime::run_worker(rt, cancel)
                .await
                .map_err(Into::into),
        )
    });
    Ok(())
}

/// Fold a finished serve task into the running outcome, keeping the first error
/// (labelled with the originating service). A clean exit and a panic are handled;
/// the first non-`Ok` wins so a later shutdown-triggered exit can't mask it.
fn record(
    outcome: &mut Result<(), BoxErr>,
    joined: Result<(&'static str, Result<(), BoxErr>), JoinError>,
) {
    let err: BoxErr = match joined {
        Ok((_name, Ok(()))) => return,
        Ok((name, Err(e))) => format!("{name}: {e}").into(),
        Err(e) => Box::new(e),
    };
    if outcome.is_ok() {
        *outcome = Err(err);
    }
}

/// Stop the embedded Postgres (a no-op in external-DB mode). A shutdown error is
/// surfaced only if the composite had no earlier error to report.
async fn stop_pg(
    pg_handle: Option<managed_postgres::EmbeddedPg>,
    outcome: &mut Result<(), BoxErr>,
) {
    if let Some(pg_handle) = pg_handle
        && let Err(e) = pg_handle.shutdown().await
        && outcome.is_ok()
    {
        *outcome = Err(e.into());
    }
}
