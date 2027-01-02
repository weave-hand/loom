//! `loom`: the single self-contained binary. Self-extracts the embedded Postgres
//! (when embedded and no external bin dir is set), then runs the composite with a
//! SIGINT/SIGTERM-driven graceful shutdown.
use std::collections::HashMap;

use standalone::StandaloneAddrs;

type BoxErr = Box<dyn std::error::Error + Send + Sync>;

const DEFAULT_QUERY_API_ADDR: &str = "0.0.0.0:8080";
const DEFAULT_INGEST_ADDR: &str = "0.0.0.0:8081";

#[tokio::main]
async fn main() -> Result<(), BoxErr> {
    let mut env = service_runtime::env_map();

    // Logging always; OTLP metrics only when LOOM_OTLP_ENDPOINT is set. Held for
    // the whole of `main` so its Drop performs the bounded final flush — which is
    // what covers the create-admin and migrate-and-exit early returns below.
    let _observability = service_runtime::init_observability(
        &service_runtime::ObservabilityConfig::from_map(&env, "loom")?,
    );

    // Out-of-band first-admin bootstrap. `loom create-admin --username <u>` reads
    // the password from stdin (prompt to stderr); no network path.
    if std::env::args().nth(1).as_deref() == Some("create-admin") {
        return create_admin_cli().await;
    }

    // Registered immediately after the env snapshot — before the migrate-and-exit
    // gate below and, on the normal boot path, before the embedded-Postgres
    // self-extraction (the slowest startup step in the tree) — so a SIGTERM
    // arriving during that window is caught here instead of hitting the kernel
    // default and killing the process outright. Harmless on the early-return
    // paths (`create-admin` returns before this point; migrate-and-exit below
    // just leaves this handle unused and it is dropped with the process).
    let shutdown = service_runtime::Shutdown::install(service_runtime::shutdown_timeout(&env)?);
    // Read and validated, never applied — the exact twin of the
    // `LOOM_SHUTDOWN_TIMEOUT_MS` treatment above. The composite's own drain is
    // deliberately unbounded (see `spawn_ingest`/`spawn_query_api`), so
    // `LOOM_SHUTDOWN_DELAY_MS` has nothing to wire into here; but a typo'd
    // value must still fail startup rather than being silently ignored, as it
    // would be if this binary never looked at the var at all.
    let _validated_delay: std::time::Duration = service_runtime::shutdown_delay(&env)?;

    // Migrate-and-exit works for the loom image too (chart one-shot migrator).
    // This path targets an EXTERNAL/managed PG (it connects to `cfg.db`), so it runs
    // before any embedded `extract_pg` and does not set `LOOM_PG_MODE=embedded`.
    if service_runtime::migrate_requested(&env) {
        let cfg = service_runtime::Config::from_map(&env)?;
        service_runtime::run_migrations(&cfg.db).await?;
        return Ok(());
    }

    // Embedded + no external bin dir: self-extract the baked-in PG and inject it.
    // Runs AFTER the migrate gate above (that path targets an external PG).
    extract_embedded_pg(&mut env)?;

    let cfg = service_runtime::Config::from_map(&env)?;
    let addrs = resolve_addrs(&env)?;
    let tuning = standalone::StandaloneTuning::from_map(&env)?;

    // Binds the optional admin listener here, AFTER the create-admin and
    // migrate-and-exit returns above, so neither one-shot mode ever binds a
    // port. Yields the composite's readiness sender.
    let ready_tx = spawn_admin_listener(&env, &shutdown).await?;

    // The composite is deliberately NOT wrapped in `run_bounded`: cutting its
    // drain short would skip stopping the embedded Postgres, which is worse
    // than waiting.
    standalone::run(cfg, addrs, tuning, shutdown.signalled(), ready_tx).await
}

/// Embedded mode with no externally supplied bin dir: self-extract the baked-in
/// Postgres under `LOOM_DATA_PATH/cache` and inject its `bin`/`lib` paths into
/// the env snapshot. A no-op in every other mode.
fn extract_embedded_pg(env: &mut HashMap<String, String>) -> Result<(), BoxErr> {
    let embedded = env.get("LOOM_PG_MODE").map(String::as_str) == Some("embedded");
    if !embedded || env.contains_key("LOOM_PG_BIN_DIR") {
        return Ok(());
    }
    let data_path = env
        .get("LOOM_DATA_PATH")
        .ok_or_else(|| -> BoxErr { "LOOM_DATA_PATH is required in embedded mode".into() })?;
    let cache_root = std::path::Path::new(data_path).join("cache");
    std::fs::create_dir_all(&cache_root)?;
    let ex = managed_postgres_embed::extract_pg(&cache_root)?;
    env.insert("LOOM_PG_BIN_DIR".into(), ex.bin_dir.display().to_string());
    env.insert(
        "LOOM_PG_LD_LIBRARY_PATH".into(),
        ex.lib_dir.display().to_string(),
    );
    Ok(())
}

/// Optional admin listener (`LOOM_ADMIN_ADDR`; absent ⇒ not served). ONE
/// listener for the whole composite: this is a single process running all four
/// services, so there is one `LOOM_ADMIN_ADDR` and one readiness answer. Bound
/// eagerly, so an operator who asked for the port gets a hard startup failure
/// rather than a silently-down probe endpoint; the caller is responsible for
/// only reaching here on the normal boot path (never a one-shot mode).
///
/// Readiness is gated on the composite's own `ready` signal, which fires only
/// once engine, worker, ingest and query-api have all bound (`standalone::run`)
/// — the reason this binary now passes a real sender where it used to throw the
/// channel away. The returned sender is that signal's input.
async fn spawn_admin_listener(
    env: &HashMap<String, String>,
    shutdown: &service_runtime::Shutdown,
) -> Result<tokio::sync::oneshot::Sender<()>, BoxErr> {
    let readiness = loom_lifecycle::Readiness::new();
    if let Some(admin) = loom_lifecycle::admin_addr(env)? {
        loom_lifecycle::spawn_admin(admin, readiness.clone(), shutdown.signalled()).await?;
    }
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    drop(tokio::spawn(async move {
        if ready_rx.await.is_ok() {
            readiness.mark_ready();
        }
    }));
    Ok(ready_tx)
}

async fn create_admin_cli() -> Result<(), BoxErr> {
    use std::io::Write;
    let mut username = None;
    let mut args = std::env::args().skip(2);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--username" => username = args.next(),
            "--password-stdin" => {} // password always read from stdin
            other => return Err(format!("unknown create-admin arg: {other}").into()),
        }
    }
    let username = username.ok_or_else(|| -> BoxErr { "--username is required".into() })?;

    // Read one line of password from stdin (works piped and interactive).
    let mut stderr = std::io::stderr();
    write!(stderr, "Password: ")?;
    stderr.flush()?;
    let mut password = String::new();
    std::io::stdin().read_line(&mut password)?;
    let password = password.trim_end_matches(['\n', '\r']).to_string();

    let env = service_runtime::env_map();
    let cfg = service_runtime::Config::from_map(&env)?;
    let pool = service_runtime::build_pool(&cfg.db).await?;
    let cp = service_runtime::control_plane(pool, cfg.lock_timeout);
    service_runtime::create_admin::run_create_admin(&cp, &username, &password).await?;
    #[expect(
        clippy::print_stdout,
        reason = "CLI subcommand result — the intended user-facing confirmation"
    )]
    {
        println!("created admin '{username}' and sealed the instance");
    }
    Ok(())
}

fn resolve_addrs(env: &HashMap<String, String>) -> Result<StandaloneAddrs, BoxErr> {
    let parse = |key: &str, default: &str| -> Result<std::net::SocketAddr, BoxErr> {
        let raw = env.get(key).map_or(default, String::as_str);
        raw.parse()
            .map_err(|e| -> BoxErr { format!("{key} `{raw}` invalid: {e}").into() })
    };
    let engine_socket = env
        .get("LOOM_ENGINE_SOCKET")
        .cloned()
        .ok_or_else(|| -> BoxErr { "LOOM_ENGINE_SOCKET is required".into() })?;
    Ok(StandaloneAddrs {
        query_api: parse("LOOM_QUERY_API_BIND_ADDR", DEFAULT_QUERY_API_ADDR)?,
        ingest: parse("LOOM_INGEST_BIND_ADDR", DEFAULT_INGEST_ADDR)?,
        engine_socket,
    })
}
