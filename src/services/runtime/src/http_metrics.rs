//! The HTTP metrics seam: one `Router -> Router` combinator that times every
//! request and records it against the route *template*.
//!
//! Applied as the outermost layer of a service's router, so it observes the whole
//! stack — including the responses auth rejects before any handler runs.

use std::sync::Arc;
use std::time::Instant;

use axum::Router;
use axum::extract::{MatchedPath, Request, State};
use axum::middleware::Next;
use axum::response::Response;
use loom_observability::HttpMetrics;

/// The `http.route` value recorded when a request matched no route.
///
/// A plain 404 carries no [`MatchedPath`], and query-api conditionally installs a
/// `ServeDir` fallback (`LOOM_UI_DIR`) whose requests likewise match no route
/// template. Those bucket under this one constant: recording the raw URI path
/// instead would let any client mint unbounded time series by hitting random
/// paths — the exact cardinality failure `loom_observability::instruments`
/// documents.
pub const UNMATCHED_ROUTE: &str = "<unmatched>";

/// Time the wrapped stack and record one observation per request.
///
/// The route is read from the [`MatchedPath`] extension, which axum inserts
/// during routing *before* it calls the layered service — so the template is
/// visible here even though this middleware is attached with `layer` rather than
/// `route_layer`.
async fn record_request(
    State(metrics): State<Arc<HttpMetrics>>,
    req: Request,
    next: Next,
) -> Response {
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| UNMATCHED_ROUTE.to_owned(), |m| m.as_str().to_owned());
    let method = req.method().as_str().to_owned();
    let started = Instant::now();
    let response = next.run(req).await;
    metrics.record(
        &route,
        &method,
        response.status().as_u16(),
        started.elapsed().as_secs_f64(),
    );
    response
}

/// Wrap every route in `router` — matched or not — with request metrics.
///
/// Attached with `layer`, deliberately NOT `route_layer`: `route_layer` skips
/// requests that matched no route, so every 404 would go uncounted. `layer` maps
/// over the path router, the fallback router and the catch-all fallback alike,
/// wrapping each *after* routing, which is also why [`MatchedPath`] is still
/// readable inside [`record_request`].
///
/// Attach this LAST in a `serve()` chain so it is the outermost layer and times
/// the whole stack, auth rejections included.
// No `#[must_use]`: `Router` already carries it (clippy::double_must_use).
pub fn with_http_metrics(router: Router, metrics: Arc<HttpMetrics>) -> Router {
    router.layer(axum::middleware::from_fn_with_state(
        metrics,
        record_request,
    ))
}
