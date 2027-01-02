//! The shared internal-fault payload: every governance-fronted HTTP service
//! (ingest, query-api) renders an unexpected internal failure the same opaque
//! way — status 500, body `internal error` — while logging the real detail
//! server-side for operators. `Fault` carries that detail (and the
//! caller-supplied context describing what failed) without rendering or
//! logging anything at construction time: logging happens exactly once, at
//! [`IntoResponse::into_response`] time, so a service that stores an
//! unrendered `Fault` inside an error variant (e.g. ingest's error enum)
//! never double-logs or logs a fault that was ultimately discarded.

use std::fmt::Display;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

/// An internal fault to render as an opaque 500. `context` names what failed
/// (for the operator-facing log line); `detail` is the underlying error's
/// `Display`, captured eagerly at construction so the error type being
/// wrapped need not outlive the `Fault`.
pub struct Fault {
    context: &'static str,
    detail: String,
}

impl Fault {
    /// Capture `context` and the `Display` of `e`. Does not log — logging
    /// happens once, at render time, so storing a `Fault` without rendering
    /// it never produces an operator log line.
    pub fn new(context: &'static str, e: impl Display) -> Self {
        Self {
            context,
            detail: e.to_string(),
        }
    }
}

impl IntoResponse for Fault {
    fn into_response(self) -> Response {
        tracing::error!(error = %self.detail, "{}", self.context);
        (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response()
    }
}
