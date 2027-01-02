//! Governed-serving accounting for the engine's governed SQL plane: the
//! [`CountingStream`] adapter that counts rows as they stream past, and the
//! process-wide [`QueryMetrics`] handle it records into.
//!
//! # Why this instruments the governed plane ONLY
//!
//! The obvious-looking seam — `FlightDataService::encode_response` — is shared
//! by six planes (plain SQL, as-of SQL, governed SQL, vector search, mv-delta
//! and the file-ticket plane), so instrumenting it would count the zero-pool
//! worker's bulk FILE READS and the internal mv/vector planes as "governed
//! queries" under an attribute set with no plane key. It would also still MISS a
//! plane: `do_get_mv_enrich` deliberately hand-rolls the same encoder wrapping
//! to attach a schema to an empty result. And it is an associated fn with no
//! `&self`, no metrics handle and no start `Instant`, so threading those through
//! would rewrite all six call sites for metrics nobody asked for. Hence: one
//! adapter, applied at the one call site that means "a client ran a governed
//! query".
//!
//! # Why the count is taken HERE and not after the encoder
//!
//! `encode_response`'s input is a `Stream<Item = Result<RecordBatch,
//! FlightError>>` — the last point at which `RecordBatch::num_rows()` is still
//! visible. `FlightDataEncoderBuilder` turns those items into `FlightData`
//! (possibly re-chunked), where the row count is gone. Counting as the batches
//! pass is therefore the only way to get rows without a second pass over the
//! data.

use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_flight::error::FlightError;
use futures::Stream;
use loom_observability::{METER_NAME, QueryMetrics, QueryOutcome};

/// The item shape the governed plane hands to the Flight encoder, boxed.
///
/// Boxed (rather than making [`CountingStream`] generic) for the same reason
/// `engine_serving::DeadlineStream` holds a `SendableRecordBatchStream`: a
/// pinned box is `Unpin`, so `poll_next` needs no pin projection and the adapter
/// needs no `pin-project` dependency. One allocation per query, against a path
/// that is already boxing for the `DoGetStream` response.
pub type GovernedBatchStream =
    Pin<Box<dyn Stream<Item = Result<RecordBatch, FlightError>> + Send + 'static>>;

/// The engine process's governed-query instruments, built on first use.
///
/// **Deliberately a `OnceLock` filled on first governed query, not a `LazyLock`
/// or an eagerly-built `static`.** `opentelemetry::global::meter()` returns a
/// `Meter` bound to the provider installed *at call time*, and upstream is
/// explicit that a `Meter` taken before the global provider is installed never
/// reflects the later change — so an instrument built at load time silently
/// binds to the no-op provider and records into a void forever. The binary
/// installs the real provider in `init_observability` at the top of `main`; by
/// the time a client's first governed query reaches this path the Flight server
/// is already serving, so this `get_or_init` is guaranteed to run after it.
///
/// A process-wide handle rather than a `FlightDataService` field because that
/// struct is built with a plain struct literal at seven call sites across four
/// crates; a new field would be a mechanical edit of all of them for no
/// behavioural gain. The instruments are immutable and shared, so one per
/// process is the right lifetime anyway.
static GOVERNED_QUERY_METRICS: OnceLock<Arc<QueryMetrics>> = OnceLock::new();

/// The process-wide governed-query instruments (see [`GOVERNED_QUERY_METRICS`]).
#[must_use]
pub fn governed_query_metrics() -> Arc<QueryMetrics> {
    Arc::clone(
        GOVERNED_QUERY_METRICS
            .get_or_init(|| Arc::new(QueryMetrics::new(&opentelemetry::global::meter(METER_NAME)))),
    )
}

/// Counts the rows a governed result stream actually delivers and records the
/// query's outcome, duration and row count **exactly once, from `Drop`**.
///
/// Recording from `Drop` rather than from the `Poll::Ready(None)` end-of-stream
/// branch is load-bearing: a Flight client that disconnects (or a caller that
/// gives up) mid-stream drops the response without ever polling it to
/// completion, and an end-of-stream-only recorder would let those abandoned
/// queries vanish from the metric entirely — exactly the queries an operator
/// most wants to see. `Drop` runs once per value, so it is also what makes
/// "exactly one record per query" a language guarantee instead of a latch.
///
/// The duration is measured from a caller-supplied `Instant` so it covers
/// catalog registration and planning, not just the streaming phase.
pub struct CountingStream {
    inner: GovernedBatchStream,
    metrics: Arc<QueryMetrics>,
    started: Instant,
    rows: u64,
    outcome: QueryOutcome,
}

impl CountingStream {
    /// Wrap `inner`, recording into `metrics` on drop. `started` is the clock the
    /// duration is measured against — take it before planning.
    ///
    /// `metrics` is injected rather than fetched from
    /// [`governed_query_metrics`] so the adapter can be driven in a unit test
    /// against a stub-exporter-backed provider.
    #[must_use]
    pub fn new(inner: GovernedBatchStream, metrics: Arc<QueryMetrics>, started: Instant) -> Self {
        Self {
            inner,
            metrics,
            started,
            rows: 0,
            // Optimistic: only a planning fault (recorded by the caller, which
            // never builds this adapter) or an error ITEM makes a query a
            // failure. A stream abandoned mid-flight by the client is not the
            // engine failing, so it stays a success with a partial row count.
            outcome: QueryOutcome::Success,
        }
    }

    /// Rows delivered so far. Also the value `Drop` will record.
    #[must_use]
    pub fn rows_seen(&self) -> u64 {
        self.rows
    }

    /// The outcome `Drop` will record, given what has been polled so far.
    #[must_use]
    pub fn outcome(&self) -> QueryOutcome {
        self.outcome
    }
}

impl Stream for CountingStream {
    type Item = Result<RecordBatch, FlightError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Every field is `Unpin` (`inner` is a `Pin<Box<_>>`), so `get_mut` is
        // sound and needs no projection — same argument as `DeadlineStream`.
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_next(cx);
        match &polled {
            // `saturating_add` rather than `+`: a u64 row total cannot realistically
            // overflow, but a wrap would silently corrupt the metric, and this is
            // not a path worth panicking on.
            Poll::Ready(Some(Ok(batch))) => {
                this.rows = this.rows.saturating_add(batch.num_rows() as u64);
            }
            // Latched: one bad item makes the whole query a failure, and a stream
            // may keep yielding after it.
            Poll::Ready(Some(Err(_))) => this.outcome = QueryOutcome::Failure,
            Poll::Ready(None) | Poll::Pending => {}
        }
        polled
    }
}

impl Drop for CountingStream {
    fn drop(&mut self) {
        self.metrics.record(
            self.outcome,
            self.started.elapsed().as_secs_f64(),
            self.rows,
        );
    }
}
