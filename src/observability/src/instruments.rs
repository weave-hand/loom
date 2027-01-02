//! Every metric loom emits, named in one place.
//!
//! # The cardinality contract
//!
//! An OTLP time series is minted per distinct attribute-value tuple, so an
//! attribute carrying a *user-controlled* value is an unbounded series
//! generator — the failure mode that takes a collector down and is invisible
//! until it does. Therefore, **no attribute in this file may ever carry an
//! object id, dataset name, table name, type name, subject/user, SQL text, or
//! any other unbounded value.** The only permitted values are:
//!
//! - route *templates* (`/objects/{type}`, never the expanded path),
//! - HTTP methods and a 3-value-wide status *class*,
//! - members of the closed job-kind set ([`KNOWN_JOB_KINDS`], plus the literal
//!   [`UNKNOWN_JOB_KIND`] for anything else), and
//! - the closed outcome/state enums below.
//!
//! A future "just add one more label" change is what this comment exists to
//! stop. If a new attribute's value set is not provably finite and small, it
//! does not belong here.

use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use opentelemetry::{KeyValue, Value};

// ---------------------------------------------------------------------------
// Instrument names. semconv where a convention exists, `loom.` where it does not
// — squatting an unclaimed semconv name would be worse than an explicit vendor
// prefix.
// ---------------------------------------------------------------------------

/// Real semconv: HTTP server request duration, in seconds.
pub const HTTP_DURATION: &str = "http.server.request.duration";
/// NOT semconv — semconv's answer to "how many requests" is the duration
/// histogram's own count. Kept because the spec asks for a counter, but under
/// `loom.` so it cannot be mistaken for the standard name.
pub const HTTP_COUNT: &str = "loom.http.server.request.count";
/// Jobs dequeued by a worker.
pub const JOB_STARTED: &str = "loom.job.started";
/// Jobs that reached a terminal outcome.
pub const JOB_FINISHED: &str = "loom.job.finished";
/// Job wall-clock duration, in seconds.
pub const JOB_DURATION: &str = "loom.job.duration";
/// Queue depth by kind and state.
pub const QUEUE_DEPTH: &str = "loom.queue.depth";
/// Governed engine queries served.
pub const QUERY_COUNT: &str = "loom.engine.query.count";
/// Governed engine query duration, in seconds.
pub const QUERY_DURATION: &str = "loom.engine.query.duration";
/// Rows returned by a governed engine query.
pub const QUERY_ROWS: &str = "loom.engine.query.rows";

// ---------------------------------------------------------------------------
// Attribute keys.
// ---------------------------------------------------------------------------

/// semconv: the matched route **template**.
pub const ATTR_HTTP_ROUTE: &str = "http.route";
/// semconv: the request method.
pub const ATTR_HTTP_METHOD: &str = "http.request.method";
/// Ours, deliberately: semconv's `http.response.status_code` means the literal
/// code, so using that key to carry `2xx` would be a lie.
pub const ATTR_HTTP_STATUS_CLASS: &str = "loom.http.status_class";
/// Ours: the queue job kind, clamped to the closed set.
pub const ATTR_JOB_KIND: &str = "loom.job.kind";
/// Ours: how a job ended.
pub const ATTR_JOB_OUTCOME: &str = "loom.job.outcome";
/// Ours: which queue bucket a depth sample describes.
pub const ATTR_JOB_STATE: &str = "loom.job.state";
/// Ours: whether a governed query succeeded.
pub const ATTR_QUERY_OUTCOME: &str = "loom.query.outcome";

/// The instrumentation scope every loom meter is taken under.
pub const METER_NAME: &str = "loom";

/// The closed set of queue job kinds, mirroring
/// `control_plane_core::KNOWN_JOB_KINDS`.
///
/// Duplicated rather than imported because this crate is deliberately a leaf
/// (reachable from the control plane, the services *and* the zero-pool worker
/// binary alike), so it must not depend on `control-plane/core`. The drift is
/// guarded by an equality assertion in `tests/instruments.rs`, which *does*
/// depend on core.
pub const KNOWN_JOB_KINDS: &[&str] = &[
    "flush_table",
    "gc_table",
    "compact_table",
    "build_vector_index",
    "stream_consolidate",
    "transform",
    "typed-transform",
    "stream_mv",
    "sweep_orphans",
];

/// The label a job kind outside [`KNOWN_JOB_KINDS`] is recorded as.
pub const UNKNOWN_JOB_KIND: &str = "unknown";

/// The HTTP methods recorded verbatim. Anything else becomes
/// [`OTHER_HTTP_METHOD`] — semconv's own answer to extension methods, and what
/// keeps a client sending `FOO /` from minting a series per garbage verb.
pub const KNOWN_HTTP_METHODS: &[&str] = &[
    "GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH",
];

/// semconv's placeholder for a method outside [`KNOWN_HTTP_METHODS`].
pub const OTHER_HTTP_METHOD: &str = "_OTHER";

/// Clamp a job kind to the closed set.
///
/// The kind reaching the worker loop comes from a database row and the dispatch
/// match has an "unknown job kind" fall-through, so an unrecognised kind is
/// reachable in production. One `find` makes the label set provably finite where
/// the raw string would let a single rogue enqueue mint unbounded series.
fn clamp_job_kind(kind: &str) -> &'static str {
    KNOWN_JOB_KINDS
        .iter()
        .copied()
        .find(|known| *known == kind)
        .unwrap_or(UNKNOWN_JOB_KIND)
}

/// Clamp an HTTP method to the closed set (see [`KNOWN_HTTP_METHODS`]).
fn clamp_method(method: &str) -> &'static str {
    KNOWN_HTTP_METHODS
        .iter()
        .copied()
        .find(|known| *known == method)
        .unwrap_or(OTHER_HTTP_METHOD)
}

/// Bucket an HTTP status code into its class. Finite by construction — the whole
/// point of not recording the literal code.
#[expect(
    clippy::integer_division,
    reason = "truncating to the hundreds digit is exactly the bucketing wanted"
)]
fn status_class(status: u16) -> &'static str {
    match status / 100 {
        1 => "1xx",
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        5 => "5xx",
        _ => "other",
    }
}

/// How a job ended. Closed set — the four outcomes `Worker::run` can observe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobOutcome {
    /// Handler returned `Ok(())`.
    Success,
    /// Handler failed with a retry policy; the job goes back on the queue.
    Retry,
    /// Handler failed terminally; the job was abandoned.
    Abandon,
    /// Handler panicked.
    Panic,
}

impl JobOutcome {
    /// The attribute value for this outcome.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Retry => "retry",
            Self::Abandon => "abandon",
            Self::Panic => "panic",
        }
    }
}

/// Which queue bucket a depth sample describes. Closed set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueState {
    /// Claimable now (includes rows whose worker lock has lapsed, because
    /// `dequeue` treats those as eligible).
    Available,
    /// Claimed by a worker and not yet terminal.
    Running,
}

impl QueueState {
    /// The attribute value for this state.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Running => "running",
        }
    }
}

/// Whether a governed query succeeded. Closed set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryOutcome {
    /// The stream completed without error.
    Success,
    /// Planning failed or the stream yielded an error item.
    Failure,
}

impl QueryOutcome {
    /// The attribute value for this outcome.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failure => "failure",
        }
    }
}

/// Build a `KeyValue` from a static key and a static value — the only shape any
/// attribute in this module is allowed to take except the route template.
fn kv(key: &'static str, value: &'static str) -> KeyValue {
    KeyValue::new(key, value)
}

/// HTTP server metrics, recorded by the `service_runtime` middleware.
pub struct HttpMetrics {
    requests: Counter<u64>,
    duration: Histogram<f64>,
}

impl HttpMetrics {
    /// Build the instruments from `meter`.
    ///
    /// Takes the meter rather than reaching for `global::meter` itself so tests
    /// can inject a stub-backed provider — and so the
    /// `init_observability`-before-instruments ordering constraint is visible at
    /// the call site instead of hidden in here.
    #[must_use]
    pub fn new(meter: &Meter) -> Self {
        Self {
            requests: meter
                .u64_counter(HTTP_COUNT)
                .with_unit("1")
                .with_description("HTTP server requests handled, by route and status class")
                .build(),
            duration: meter
                .f64_histogram(HTTP_DURATION)
                .with_unit("s")
                .with_description("HTTP server request duration")
                .build(),
        }
    }

    /// Record one handled request. `route` MUST be a route template
    /// (`/objects/{type}`) or a bounded placeholder — never an expanded path.
    pub fn record(&self, route: &str, method: &str, status: u16, secs: f64) {
        let attrs = [
            KeyValue::new(ATTR_HTTP_ROUTE, Value::from(route.to_owned())),
            kv(ATTR_HTTP_METHOD, clamp_method(method)),
            kv(ATTR_HTTP_STATUS_CLASS, status_class(status)),
        ];
        self.requests.add(1, &attrs);
        self.duration.record(secs, &attrs);
    }
}

/// Queue job metrics, recorded by `control_plane_worker::Worker::run`.
pub struct JobMetrics {
    started: Counter<u64>,
    finished: Counter<u64>,
    duration: Histogram<f64>,
}

impl JobMetrics {
    /// Build the instruments from `meter` (see [`HttpMetrics::new`]).
    #[must_use]
    pub fn new(meter: &Meter) -> Self {
        Self {
            started: meter
                .u64_counter(JOB_STARTED)
                .with_unit("1")
                .with_description("Queue jobs dequeued by a worker")
                .build(),
            finished: meter
                .u64_counter(JOB_FINISHED)
                .with_unit("1")
                .with_description("Queue jobs that reached a terminal outcome")
                .build(),
            duration: meter
                .f64_histogram(JOB_DURATION)
                .with_unit("s")
                .with_description("Queue job handler wall-clock duration")
                .build(),
        }
    }

    /// Record a dequeue. `kind` is clamped to [`KNOWN_JOB_KINDS`].
    pub fn started(&self, kind: &str) {
        self.started
            .add(1, &[kv(ATTR_JOB_KIND, clamp_job_kind(kind))]);
    }

    /// Record a terminal outcome and the handler's wall-clock duration.
    pub fn finished(&self, kind: &str, outcome: JobOutcome, secs: f64) {
        let attrs = [
            kv(ATTR_JOB_KIND, clamp_job_kind(kind)),
            kv(ATTR_JOB_OUTCOME, outcome.as_str()),
        ];
        self.finished.add(1, &attrs);
        self.duration.record(secs, &attrs);
    }
}

/// Queue-depth gauge, sampled by the engine (the only process that owns PG).
pub struct QueueMetrics {
    depth: Gauge<u64>,
}

impl QueueMetrics {
    /// Build the instrument from `meter` (see [`HttpMetrics::new`]).
    #[must_use]
    pub fn new(meter: &Meter) -> Self {
        Self {
            depth: meter
                .u64_gauge(QUEUE_DEPTH)
                .with_unit("1")
                .with_description("Queue jobs by kind and state")
                .build(),
        }
    }

    /// Record one (kind, state) depth sample.
    ///
    /// A synchronous gauge retains its last value, so the sampler MUST record an
    /// explicit `0` for every (kind, state) pair its query did not return —
    /// otherwise a drained queue reports its last non-zero depth forever.
    pub fn record(&self, kind: &str, state: QueueState, count: u64) {
        self.depth.record(
            count,
            &[
                kv(ATTR_JOB_KIND, clamp_job_kind(kind)),
                kv(ATTR_JOB_STATE, state.as_str()),
            ],
        );
    }
}

/// Governed-serving metrics, recorded by the engine's governed query path.
pub struct QueryMetrics {
    queries: Counter<u64>,
    duration: Histogram<f64>,
    rows: Histogram<u64>,
}

impl QueryMetrics {
    /// Build the instruments from `meter` (see [`HttpMetrics::new`]).
    #[must_use]
    pub fn new(meter: &Meter) -> Self {
        Self {
            queries: meter
                .u64_counter(QUERY_COUNT)
                .with_unit("1")
                .with_description("Governed engine queries served")
                .build(),
            duration: meter
                .f64_histogram(QUERY_DURATION)
                .with_unit("s")
                .with_description("Governed engine query duration, including planning")
                .build(),
            rows: meter
                .u64_histogram(QUERY_ROWS)
                .with_unit("1")
                .with_description("Rows returned by a governed engine query")
                .build(),
        }
    }

    /// Record one governed query.
    pub fn record(&self, outcome: QueryOutcome, secs: f64, rows: u64) {
        let attrs = [kv(ATTR_QUERY_OUTCOME, outcome.as_str())];
        self.queries.add(1, &attrs);
        self.duration.record(secs, &attrs);
        self.rows.record(rows, &attrs);
    }
}
