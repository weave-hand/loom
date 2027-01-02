//! Zero-pool flush/GC/compact worker binary.
//!
//! Reads `LOOM_ENGINE_SOCKET` (required), `LOOM_WORKER_ID` (default: random uuid),
//! `LOOM_LOCK_TIMEOUT_MS` (default: 5000), and `LOOM_WAREHOUSE_URI` (required —
//! this binary is postgres-free, so it has no `Config`/data_path to fall back on).
//! Resolves those into a [`worker::runtime::WorkerRuntime`] and hands off to
//! `run_worker`, which connects to the engine over a UDS and drains `flush_table`,
//! `gc_table`, `compact_table`, `sweep_orphans`, `transform`, `typed-transform`,
//! `stream_consolidate`, `stream_mv`, and `build_vector_index` jobs. No Postgres in
//! the dep closure — the engine owns PG.
//!
//! The composition itself lives in the library so this binary and the standalone
//! composite (`//src/services/standalone`) cannot drift.

use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // One env snapshot drives both the bootstrap reads and the composed config.
    let env = loom_config::env_map();

    // Logging always; OTLP metrics only when LOOM_OTLP_ENDPOINT is set. This
    // binary is postgres-free and cannot depend on `service_runtime`, so it
    // reaches the leaf crate directly. Held for the whole of `main` so its Drop
    // performs the bounded final flush.
    let _observability = loom_observability::init_observability(
        &loom_observability::ObservabilityConfig::from_map(&env, "loom-worker")?,
    );

    // Registered immediately after the env snapshot, before any of the config
    // parsing/store-building work below — a SIGTERM arriving during that
    // window is caught here instead of hitting the kernel default and killing
    // the process outright. SIGTERM is what container runtimes send; the
    // previous `ctrl_c()`-only listener (SIGINT) meant every Kubernetes
    // rolling restart SIGKILLed this process with a job in flight.
    // `run_bounded` (below) keeps a wedged job from holding the process past
    // the termination grace period — its lease then lapses and reclaim re-runs
    // it.
    let shutdown = loom_lifecycle::Shutdown::install(loom_lifecycle::shutdown_timeout(&env)?);

    let socket = env
        .get("LOOM_ENGINE_SOCKET")
        .ok_or("LOOM_ENGINE_SOCKET must be set")?
        .clone();
    let worker_id = env
        .get("LOOM_WORKER_ID")
        .cloned()
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    // Strict parse (matches `service_runtime::Config`): a malformed value fails startup
    // rather than silently falling back — the same no-lossy-`.ok()` rule as the tuning seam.
    let mut lease_ms: u64 = 5000;
    loom_config::overlay_opt(&env, "LOOM_LOCK_TIMEOUT_MS", &mut lease_ms)?;
    let lease = Duration::from_millis(lease_ms);

    // Compose worker config as defaults < file < env (see `JobConfig`'s `LayeredConfig`).
    let wcfg: datafusion_io::JobConfig = loom_config::load(&env)?;

    let store_cfg = store_config::ObjectStoreConfig::parse_from_env(&env)?;
    let write = Arc::new(store_config::build_write_store(&store_cfg)?);
    let mut threshold_bytes: i64 = 128 * 1024 * 1024;
    loom_config::overlay_opt(&env, "LOOM_COMPACT_THRESHOLD_BYTES", &mut threshold_bytes)?;

    // Optional admin listener (`LOOM_ADMIN_ADDR`; absent ⇒ not served), bound
    // eagerly so an operator who asked for the port gets a hard startup failure
    // rather than a silently-down probe endpoint. This binary has no migrate
    // gate (the engine owns PG) and no listener of its own — the worker loop
    // dials out — so readiness is marked once everything it needs is built and
    // the loop is about to run. Before this the worker was unprobeable, which is
    // why the chart asserted its container had no probes.
    let readiness = loom_lifecycle::Readiness::new();
    if let Some(admin) = loom_lifecycle::admin_addr(&env)? {
        loom_lifecycle::spawn_admin(admin, readiness.clone(), shutdown.signalled()).await?;
    }
    readiness.mark_ready();

    loom_lifecycle::run_bounded(
        &shutdown,
        Box::pin(worker::runtime::run_worker(
            worker::runtime::WorkerRuntime {
                socket,
                worker_id,
                lease,
                write,
                jobs: wcfg,
                compact_threshold_bytes: threshold_bytes,
            },
            shutdown.token(),
        )),
    )
    .await?;
    Ok(())
}
