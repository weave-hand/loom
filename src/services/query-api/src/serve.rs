//! The query-api service seam: connect the engine clients, build the read router,
//! and serve it on a pre-bound TCP listener until `shutdown` resolves.
use std::future::Future;
use std::sync::Arc;

use control_plane_core::ControlPlane;

use crate::engine_client::EngineServingClient;
use crate::http::{AppState, router};
use crate::serving::{ActionEngine, ServingEngine};

type BoxErr = Box<dyn std::error::Error + Send + Sync>;

pub async fn serve(
    cfg: &service_runtime::Config,
    direct: Arc<dyn ControlPlane>,
    auth: service_runtime::AuthState,
    engine_socket: String,
    // Already-built readiness checks rather than a `PgPool`: query-api
    // deliberately carries no `//third-party:sqlx` dependency, so the
    // Postgres check is built by the caller (which already holds the pool).
    // Generalised from a single `pg_ready` check to the caller's full list so
    // `main` can also hand in the shutdown check — checks the caller owns, in
    // registration order.
    checks: Vec<Arc<dyn service_runtime::ReadyCheck>>,
    listener: tokio::net::TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), BoxErr> {
    let env = service_runtime::env_map();
    let app_cfg: crate::config::QueryApiConfig = service_runtime::load(&env)?;

    // Dial the engine before the router is composed — every read, action and probe
    // below is served through one of these clients.
    let EngineClients {
        gov,
        serving,
        action: action_engine,
        health: health_flight,
    } = connect_engine_clients(&engine_socket).await?;

    // Governance reads relocate to the engine wire; queue() still delegates to `pg`.
    let cp: Arc<dyn ControlPlane> = Arc::new(crate::wire_control_plane::WireControlPlane::new(
        gov,
        direct.clone(),
    ));

    // Clones for the optional Flight export server, captured before `cp` is moved into AppState.
    let cp_flight = cp.clone();
    let auth_flight: Arc<dyn control_plane_core::Auth + Send + Sync> = auth.auth.clone();

    // Clones for the optional external Flight SQL wire, captured before `cp`/`auth` move —
    // same pattern as the export's `cp_flight`/`auth_flight` above.
    let cp_sql = cp.clone();
    let auth_sql: Arc<dyn control_plane_core::Auth + Send + Sync> = auth.auth.clone();

    let admin_state = service_runtime::AdminState {
        auth: auth.auth.clone(),
        cp: direct.clone(),
    };
    let max_ttl = service_runtime::service_token_max_ttl(&env)?;

    let naming = std::sync::Arc::new(lineage_naming::LineageNaming::from_object_store(
        &cfg.object_store,
    ));

    let app = service_runtime::protect(
        router(AppState {
            cp,
            serving,
            action_engine,
            default_limit: app_cfg.serving.default_limit,
            gc_retention: cfg.gc_retention,
            naming,
        }),
        auth.clone(),
    )
    .merge(service_runtime::login_routes(auth.clone()))
    .merge(service_runtime::session_routes(auth.clone()))
    .merge(service_runtime::admin_routes(admin_state, auth.clone()))
    .merge(service_runtime::service_account_routes(
        auth,
        direct.clone(),
        max_ttl,
    ))
    .merge(probe_routes(checks, health_flight));

    let app = with_web_layers(app, &env, direct);

    // Built here, not passed in: `global::meter` binds to the meter provider
    // installed *at call time*, and `main` has already run `init_observability`.
    // Taking the meter any earlier (or threading an argument down from a caller
    // that ran before init) would permanently bind the no-op provider.
    let http_metrics = Arc::new(service_runtime::HttpMetrics::new(
        &opentelemetry::global::meter(service_runtime::METER_NAME),
    ));
    // Outermost, so the timing covers the whole stack (auth rejections and the
    // probe routes included) and requests that match no route — plain 404s and
    // the optional `ServeDir` fallback — are still counted, under
    // `UNMATCHED_ROUTE`.
    let app = service_runtime::with_http_metrics(app, http_metrics);

    spawn_external_listeners(
        &app_cfg,
        &engine_socket,
        auth_flight,
        cp_flight,
        auth_sql,
        cp_sql,
    )
    .await?;

    service_runtime::serve_with_shutdown(listener, app, shutdown).await?;
    Ok(())
}

/// Layer the browser-facing extras onto the routed `app`: the dynamic OpenAPI
/// provider, then the optional static UI and CORS. Split out of [`serve`].
fn with_web_layers(
    app: axum::Router,
    env: &std::collections::HashMap<String, String>,
    openapi_cp: Arc<dyn ControlPlane>,
) -> axum::Router {
    // Dynamic OpenAPI: `/openapi.json` regenerates per request from the LIVE ontology, read
    // through the direct Postgres control plane rather than the engine-wire proxy — the
    // docs endpoint needs no engine dependency. `/docs` (Scalar) loads the live spec by URL.
    let app = service_runtime::with_openapi_provider(app, move || {
        let cp = openapi_cp.clone();
        async move { crate::live_openapi(cp).await }
    });

    // Optional UI serving (tight deploy) + CORS (detached deploy); both default off.
    let app =
        crate::web_static::with_static(app, env.get("LOOM_UI_DIR").map(std::path::PathBuf::from));
    let origins = crate::web_static::parse_allowed_origins(
        env.get("LOOM_CORS_ALLOWED_ORIGINS")
            .map_or("", String::as_str),
    );
    crate::web_static::with_cors(app, &origins)
}

/// The un-gated probe surface: the caller's readiness checks first, then
/// query-api's own engine check appended last, wrapped in
/// `service_runtime::health_routes`. Split out of [`serve`], which merges the
/// result as a sibling of the auth routes above, deliberately OUTSIDE
/// `service_runtime::protect`'s `route_layer` gate — that is what makes
/// `/livez` + `/readyz` reachable with no bearer token (#694). query-api is
/// the one service with two dependencies: the control-plane pool and the
/// engine it serves every read through.
///
/// HISTORY — before #710, dropping this merge in a UI-serving deployment was
/// SILENT here: `with_web_layers` installed an SPA `fallback_service`
/// answering 200 + index.html for ANY unmatched path, so the probes passed
/// VACUOUSLY and the pod read Ready with Postgres down. Pre-#710 images
/// still do, so chart/image skew against one stays silent; current images
/// 404 honestly, like ingest. Two tests guard the two halves: dropping this
/// merge is pinned by `composite_e2e.rs`'s `assert_probes_are_ungated`, and
/// the fallback masking it by `loom_ui_e2e::assert_unknown_path_404`
/// (`//src/ui/e2e:login`, the real composition with the bundle mounted).
fn probe_routes(
    checks: Vec<Arc<dyn service_runtime::ReadyCheck>>,
    health_flight: engine_wire::flight::FlightSqlClient,
) -> axum::Router {
    service_runtime::health_routes(
        checks
            .into_iter()
            .chain([crate::health::engine_ready_check(health_flight)])
            .collect(),
    )
}

/// The four engine clients query-api dials at startup, all over the same socket.
struct EngineClients {
    /// Governance reads; the `WireControlPlane`'s engine half.
    gov: engine_wire::client::GrpcQueueClient,
    serving: Arc<dyn ServingEngine>,
    action: Arc<dyn ActionEngine>,
    /// A client of its own for the `/readyz` engine check: `EngineServingClient`'s
    /// inner `FlightSqlClient` is private, so the probe cannot borrow it. One
    /// cached client is all that is needed — its tonic channel re-dials on demand,
    /// so it detects the engine both going away and coming back (see
    /// `crate::health`).
    health: engine_wire::flight::FlightSqlClient,
}

/// Dial every engine client query-api needs. Split out of [`serve`] so that
/// function reads as config → clients → router → listeners.
async fn connect_engine_clients(engine_socket: &str) -> Result<EngineClients, BoxErr> {
    Ok(EngineClients {
        gov: engine_wire::client::GrpcQueueClient::connect(engine_socket.to_string()).await?,
        serving: Arc::new(EngineServingClient::connect(engine_socket.to_string()).await?),
        action: Arc::new(
            crate::engine_action_client::EngineActionClient::connect(engine_socket.to_string())
                .await?,
        ),
        health: engine_wire::flight::FlightSqlClient::connect(engine_socket.to_string()).await?,
    })
}

/// Start the two optional external listeners (Flight export, Flight SQL wire).
/// Split out of [`serve`]; the `cp`/`auth` clones stay in that frame because they
/// are captured before `cp`/`auth` are moved into the router, so they are passed in.
async fn spawn_external_listeners(
    app_cfg: &crate::config::QueryApiConfig,
    engine_socket: &str,
    auth_flight: Arc<dyn control_plane_core::Auth + Send + Sync>,
    cp_flight: Arc<dyn ControlPlane>,
    auth_sql: Arc<dyn control_plane_core::Auth + Send + Sync>,
    cp_sql: Arc<dyn ControlPlane>,
) -> Result<(), BoxErr> {
    // Optional external Arrow Flight export listener (opt-in via LOOM_FLIGHT_BIND_ADDR;
    // typed seam — its knobs are the typed `FlightExportTuning`, validated at config
    // load, not raw env reads, per road-flight-export-config-seam).
    if let Some(bind) = app_cfg.flight_export.bind_addr.clone() {
        spawn_flight_export(
            &bind,
            engine_socket,
            auth_flight,
            cp_flight,
            app_cfg.flight_export.max_rows,
        )
        .await?;
    }

    // Optional external Flight SQL wire (opt-in via LOOM_SQL_WIRE_BIND_ADDR; typed seam —
    // its knobs are the typed `SqlWireTuning`, the twin of the flight-export block above).
    if let Some(bind) = app_cfg.sql_wire.bind_addr.clone() {
        spawn_sql_wire(
            &bind,
            engine_socket,
            auth_sql,
            cp_sql,
            app_cfg.sql_wire.max_rows,
        )
        .await?;
    }
    Ok(())
}

async fn spawn_flight_export(
    bind: &str,
    engine_socket: &str,
    auth_flight: Arc<dyn control_plane_core::Auth + Send + Sync>,
    cp_flight: Arc<dyn ControlPlane>,
    max_rows: u32,
) -> Result<(), BoxErr> {
    use arrow_flight::flight_service_server::FlightServiceServer;

    use crate::flight_export::FlightExportService;

    let addr: std::net::SocketAddr = bind
        .parse()
        .map_err(|e| -> BoxErr { format!("LOOM_FLIGHT_BIND_ADDR `{bind}` invalid: {e}").into() })?;
    let flight_engine =
        engine_wire::flight::FlightSqlClient::connect(engine_socket.to_string()).await?;
    let export = FlightExportService::new(auth_flight, cp_flight, flight_engine, max_rows);

    // Bind eagerly so an operator who explicitly requested the export endpoint gets a hard
    // startup failure (port in use, permission) rather than a silently-down listener.
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| -> BoxErr {
            format!("binding LOOM_FLIGHT_BIND_ADDR `{addr}` failed: {e}").into()
        })?;
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let _flight_task = tokio::spawn(async move {
        tracing::info!(%addr, "starting governed Flight export server");
        if let Err(e) = tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(export))
            .serve_with_incoming(incoming)
            .await
        {
            tracing::error!(error = %e, "Flight export server exited");
        }
    });
    Ok(())
}

async fn spawn_sql_wire(
    bind: &str,
    engine_socket: &str,
    auth_sql: Arc<dyn control_plane_core::Auth + Send + Sync>,
    cp_sql: Arc<dyn ControlPlane>,
    max_rows: u32,
) -> Result<(), BoxErr> {
    use arrow_flight::flight_service_server::FlightServiceServer;

    use crate::flight_sql::FlightSqlWireService;

    let addr: std::net::SocketAddr = bind.parse().map_err(|e| -> BoxErr {
        format!("LOOM_SQL_WIRE_BIND_ADDR `{bind}` invalid: {e}").into()
    })?;
    let flight_engine =
        engine_wire::flight::FlightSqlClient::connect(engine_socket.to_string()).await?;
    let wire = FlightSqlWireService::new(auth_sql, cp_sql, flight_engine, max_rows);

    // Bind eagerly so an operator who explicitly requested the SQL wire gets a hard
    // startup failure (port in use, permission) rather than a silently-down listener.
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| -> BoxErr {
            format!("binding LOOM_SQL_WIRE_BIND_ADDR `{addr}` failed: {e}").into()
        })?;
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let _sql_wire_task = tokio::spawn(async move {
        tracing::info!(%addr, "starting external Flight SQL wire");
        if let Err(e) = tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(wire))
            .serve_with_incoming(incoming)
            .await
        {
            tracing::error!(error = %e, "Flight SQL wire server exited");
        }
    });
    Ok(())
}
