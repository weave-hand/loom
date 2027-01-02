# Observability capabilities

This document describes what loom's observability surface can do today: the
single process-setup seam every binary composes through, structured logging,
OTLP metrics push with a bounded starter metric set, the cardinality contract
that keeps that set safe, and the admin listener that finally makes the worker
and engine probeable. It is distilled from the closed register items assigned to
the subsystem and their design specs; open work is listed at the end.

_As of bd3c2c30._

## One process-setup seam

`loom_observability::init_observability` (`src/observability/src/lib.rs`) is the
single entry point every binary calls as the first statement of `main`. It
always installs the `tracing-subscriber` `fmt` layer (`RUST_LOG` via
`EnvFilter`, default `info`, `try_init`-idempotent), and additionally installs
an OTLP meter provider **when, and only when, a collector endpoint is
configured**.

It replaced `loom_lifecycle::init_tracing`, which was **deleted rather than left
as a deprecated shim** — there is exactly one way to set a loom process up, not
two. `service_runtime` re-exports the surface so the binaries that already
depend on it keep a single import; the zero-pool `worker-bin`, which cannot
depend on `service_runtime` at all, reaches the leaf crate directly.

All five binaries are wired: `ingest`, `query-api`, `engine`, `worker`, and the
`loom` standalone composite, each passing its own `service.name` default
(`loom-ingest`, `loom-query-api`, `loom-engine`, `loom-worker`, `loom`).

### The crate is a leaf, on purpose

`src/observability/` sits at the top level, a peer of `src/loom-config` rather
than a module of `service_runtime` (which is where the original spec put it).
Two constraints forced that:

- the worker's job metrics are recorded in `src/control-plane/worker`, and a
  control-plane crate must not depend on a `src/services/` crate;
- `worker-bin` is zero-pool and must not pull `control-plane/postgres` into its
  closure, so it cannot depend on `service_runtime`.

A leaf crate is reachable from the control plane, the services, and the binaries
alike. The zero-pool guard is unaffected and still verified by
`buck2 uquery "deps(//src/services/worker:worker-bin)"` being free of
`control-plane/postgres` and `sqlx`.

## Configuration

All knobs are read from the `LOOM_*` env seam through `loom_config`'s strict
parse helpers, so a **present-but-malformed value fails startup naming the key**
rather than silently defaulting — the same no-lossy-`.ok()` rule as every other
tuning seam in the tree.

| Var | Default | Meaning |
| --- | --- | --- |
| `LOOM_OTLP_ENDPOINT` | *(unset)* | Collector gRPC address. **Absent or empty ⇒ metrics entirely off.** |
| `LOOM_OTLP_INTERVAL_MS` | `60000` | Periodic reader export interval. |
| `LOOM_OTLP_TIMEOUT_MS` | `10000` | Per-export deadline handed to the exporter. |
| `LOOM_OTLP_SHUTDOWN_TIMEOUT_MS` | `2000` | Bound on the final flush at exit. |
| `LOOM_SERVICE_NAME` | per-binary | The `service.name` resource attribute. |
| `LOOM_ADMIN_ADDR` | *(unset)* | Admin listener bind address. Absent ⇒ not served. |
| `LOOM_ENGINE_QUEUE_DEPTH_TICK_MS` | `15000` | How often the engine samples queue depth. |

`LOOM_ENGINE_QUEUE_DEPTH_TICK_MS` is **milliseconds**, unlike its
`LOOM_SCHEDULER_TICK_SECS` / `LOOM_RECONCILE_TICK_SECS` neighbours on
`EngineTuning`, which are seconds. A test pins the unit, because a copy-pasted
`from_secs` would silently turn a 15-second sample into a four-hour one.

An **empty** `LOOM_OTLP_ENDPOINT` counts as absent, because a templated
deployment that renders `LOOM_OTLP_ENDPOINT=""` means "no collector", not
"export to the empty string".

### Disabled is a genuine no-op

With `LOOM_OTLP_ENDPOINT` unset there is no exporter, no periodic-reader thread,
no global meter provider, and no socket — nothing is constructed at all. This is
the default, and it is load-bearing: every fixture test, every local
`buck2 run`, and every developer machine runs without a collector, so any
regression here would have the whole test estate attempting to reach one. The
test that pins it asserts both `is_enabled() == false` **and** the absence of a
thread named `OpenTelemetry.Metrics.PeriodicReader` (read from
`/proc/self/task/*/comm`) — the flag alone would not prove no machinery started.

Recording against the disabled build is still safe and cheap: instruments bind
to the global no-op provider, so the HTTP layer and the job-loop hooks stay
attached unconditionally and no call site needs an `if metrics_enabled`.

### Transport: OTLP/gRPC, and why

`opentelemetry-otlp`'s `grpc-tonic` feature, **not** its default
`http-proto` + `reqwest-blocking-client`. The default pulls reqwest 0.13 while
the tree is on 0.12.28, which would introduce a second public major of reqwest
and the duplicate-bare-alias problem reindeer has bitten us with before.
`grpc-tonic` instead reuses the already-vendored tonic 0.14 / prost 0.14, so the
whole dependency addition is five additive crates
(`opentelemetry`, `opentelemetry-otlp`, `opentelemetry-proto`,
`opentelemetry_sdk`, `tonic-types`) with zero version movement elsewhere in the
lock.

No scrape endpoint is served. Metrics are pushed; the admin listener below is
deliberately not a `/metrics` route.

## Two upstream behaviours worked around

Both were found by reading the pinned SDK sources, and both are the kind of
thing that silently produces a system that looks instrumented and is not.

**1. The SDK ignores its own shutdown timeout.**
`SdkMeterProvider::shutdown_with_timeout(&self, _timeout: Duration)` binds its
argument and discards it, after which `PeriodicReader::shutdown` blocks on a
hard-coded five seconds carrying a literal `// TODO: Make this timeout
configurable`. Passing `LOOM_OTLP_SHUTDOWN_TIMEOUT_MS` through would look
configurable while giving every deployment a fixed 5s stall on a hung collector
— exactly the "a hung collector must not block process exit" failure the spec
names. The SDK separately warns that calling `shutdown()` from a tokio runtime
thread may deadlock.

So `Observability::shutdown` runs the provider shutdown on a detached
`std::thread` and waits on `mpsc::recv_timeout(shutdown_timeout)`, satisfying
both at once: off the runtime thread, and bounded by *our* knob below the SDK's
five. On timeout it logs and returns, abandoning the thread — the process is
exiting anyway. `shutdown(self)` and `Drop` share one `Option::take`-guarded
path, so an explicit shutdown followed by the drop is a true no-op rather than a
second teardown. The `Drop` impl is what covers the migrate-and-exit and
`create-admin` early returns, which would otherwise bypass a flush placed only
at the end of `main`.

**2. A down collector would otherwise be completely silent.**
Periodic export failures go to the SDK's `otel_*` internal-logs path, which this
build does not enable. So the exporter is wrapped in a `LoggingExporter`
decorator that logs a `tracing::warn!` **at most once per 60s** (an `AtomicU64`
of the last-logged instant, compare-and-swap), folding the suppressed-failure
count into the next message. That is the rate-limited logging the spec asks for,
and it is the only thing that makes a misconfigured endpoint diagnosable.

An exporter that fails to *build* is logged and leaves metrics off; it never
aborts startup. A collector that is down, slow, or wrong is never a serving
fault.

### Instruments must be built after init

`opentelemetry::global::meter()` returns a `Meter` bound to the provider
installed **at call time** — upstream documents that a `Meter` taken before
`set_meter_provider` "will not reflect the change". So every instrument is
constructed inside `serve()` / `Worker::run` / the engine's service
construction, after `main` has already run `init_observability`. Getting this
backwards yields a permanently empty metric set with no diagnostic, so there is
a test asserting that an instrument built before init records nothing while one
built after records.

`init_observability` must also be called **from inside a multi-threaded tokio
runtime**: tonic's lazy channel spawns a worker task, and the periodic reader
drives exports with `block_on` on its own OS thread, so the channel's buffer
worker needs another runtime thread to poll it. All five binaries satisfy this
(`#[tokio::main]`); a future caller must not move these calls onto a bare
thread.

## The starter metric set

Bounded and named in one file (`src/observability/src/instruments.rs`) so that
"add a metric" is a one-liner against an established convention, and so the
whole attribute surface is reviewable at once. Names follow OpenTelemetry
semantic conventions where a convention exists and use a `loom.` prefix where
none does — squatting an unclaimed semconv name would be worse than an explicit
vendor prefix.

| Instrument | Unit | Recorded by |
| --- | --- | --- |
| `http.server.request.duration` *(semconv)* | `s` | ingest, query-api |
| `loom.http.server.request.count` | `1` | ingest, query-api |
| `loom.job.started` / `loom.job.finished` | `1` | the shared worker loop |
| `loom.job.duration` | `s` | the shared worker loop |
| `loom.queue.depth` | `1` | the engine |
| `loom.engine.query.count` / `.duration` / `.rows` | `1` / `s` / `1` | the engine's governed path |

### The cardinality contract

An OTLP time series is minted per distinct attribute-value tuple, so an
attribute carrying a user-controlled value is an unbounded series generator —
the failure mode that takes a collector down and is invisible until it does.
**No attribute may carry an object id, dataset name, table name, type name,
subject, SQL text, or any other unbounded value.**

| Instrument | Attribute keys | Permitted values |
| --- | --- | --- |
| HTTP | `http.route`, `http.request.method`, `loom.http.status_class` | route **template** (`/objects/:type_name`), a clamped method, `2xx`…`5xx`/`other` |
| Jobs | `loom.job.kind`, `loom.job.outcome` | the closed `KNOWN_JOB_KINDS` set plus `unknown`; `success`/`retry`/`abandon`/`panic` |
| Queue | `loom.job.kind`, `loom.job.state` | the closed kind set; `available`/`running` |
| Engine query | `loom.query.outcome` | `success`/`failure` |

`loom.http.status_class` is a loom key rather than semconv's
`http.response.status_code`, because that key means the literal code and using
it for `2xx` would be a lie. A test asserts the literal code is never recorded.

Three values are **clamped rather than trusted**, because each arrives from
outside the process:

- **Route** comes from `MatchedPath`, which is absent on 404s and on
  query-api's optional `ServeDir` fallback. A miss records the constant
  `<unmatched>`, never the raw path.
- **Job kind** comes from a database row, and the worker's dispatch has an
  unknown-kind fallthrough, so an unrecognised kind is reachable. It is checked
  against `KNOWN_JOB_KINDS` and anything else records as `unknown`, making the
  label set provably finite — one rogue enqueue would otherwise mint unbounded
  series. A drift test pins the crate's local copy of that list against
  `control_plane_core::KNOWN_JOB_KINDS`.
- **HTTP method** is caller-supplied, so an extension verb records as the
  semconv `_OTHER`.

These clamps, not the counts, are what the instrument tests assert — a test that
only checked a count would not catch a raw path arriving as a label. The tests
assert the **exact set of attribute keys** on the recorded data points.

### What is instrumented, and what deliberately is not

**HTTP** is a single `Router -> Router` combinator
(`service_runtime::with_http_metrics`) attached as the outermost `.layer` of
each service's `serve()` chain, so it times the whole stack including auth
rejections. It is `.layer`, not `route_layer`, because `route_layer` skips
unmatched routes and 404s would go uncounted.

**Jobs** are instrumented at the `Worker::run` choke point in
`src/control-plane/worker`, not in the per-kind dispatch. That seam is
kind-agnostic (it covers all nine kinds and the unknown fallthrough), it is the
only place that observes a **panicking** handler, it measures real wall-clock
including heartbeat interleave, and both hosts — `worker-bin` and the standalone
composite — reach it.

**Engine serving** instruments the *governed* path only
(`do_get_governed_sql`), via a counting stream adapter inserted before the
Flight encoder, where `RecordBatch::num_rows` is still visible. It deliberately
does not instrument the shared `encode_response` tail: six planes call that,
including the zero-pool worker's bulk file reads and the internal mv/vector
planes, which are not user queries — and a seventh plane hand-rolls the same
wrapping, so the shared tail would simultaneously overcount and miss a plane.
The adapter records from its `Drop`, so a client that disconnects mid-stream is
still counted rather than vanishing from the metric.

## The admin listener

`LOOM_ADMIN_ADDR` binds a second listener serving `GET /healthz` (the process is
up) and `GET /readyz` (200 once the service is serving, 503 before) — and
nothing else. It is unauthenticated, carries no data, and is cheap enough to
poll. A test asserts a 404 on `/metrics`, pinning "nothing else in this slice".

It exists because **the worker and engine had no HTTP surface at all**, which is
why the chart asserted the worker container had no probes. They now have their
first probeable endpoint.

The listener is bound eagerly and then spawned, following the established
optional-listener idiom, so an operator who explicitly asked for the port gets a
hard startup failure on a bind error rather than a silently-down listener. It is
bound **after** the migrate gate, so the one-shot migrator never binds a port.

**It is deliberately not dependency-probing.** Readiness that actually checks
Postgres and the engine Flight handshake belongs to the main port and is
specified separately (#694); duplicating it here would be two implementations of
one idea. This `/readyz` answers the question the worker and engine could not
answer at all: *is this process past startup and serving?*

## Deployment

The chart gains a per-component `adminPort` and an `observability` block. Three
details are load-bearing:

- **The engine's admin port differs from its pod-mate's** (9091 vs 9090). The
  engine runs as a sidecar in both the query-api pod and the worker pod, and
  containers in a pod share a network namespace, so a shared port number would
  clash. Its containerPort is also named `engine-admin`, since port names are
  contractually unique pod-wide.
- **An `allow-otlp` egress NetworkPolicy** is rendered whenever an endpoint is
  set. The chart's default-deny policy blocks all egress, so without this hole
  setting `otlpEndpoint` would produce zero metrics *and*, given that export
  failures are logged and otherwise ignored, almost no diagnostics.
- **The migrations Job gets neither the admin port nor the exporter.** It runs
  the ingest image as a one-shot migrator that returns before serving, so both
  would be dead weight.

Worker and engine gain `httpGet` probes on the admin port. The ingest and
query-api probes are `httpGet` on `/livez` + `/readyz` as of #694. Every
probed container is now additionally gated by a `startupProbe` on the same
path and port as its liveness probe, so the kubelet suspends liveness and
readiness until a slow boot (e.g. `migrations.mode=onBoot`) finishes (#715).

These chart assertions (`deploy/chart/tests/render_assertions.sh`) are **not
CI-gated** — `deploy//` is off the `//src` sweep and the script needs `helm` on
PATH — so they must be run by hand against the repo's pinned helm.

## Known gaps

- **Only metrics are exported.** Traces and logs are not pushed over OTLP; the
  `fmt` subscriber remains the only log sink. Spans exist in the code but go
  nowhere but stdout.
- **No scrape endpoint.** Exposition is push-only. The admin listener is
  deliberately not a `/metrics` route, though it is where one would land.
- **Dependency-aware readiness is #694**, on the main port.
- **`loom.queue.depth` is observed by the engine only.** The worker is zero-pool
  and cannot read the queue table; `Queue::queue_depth` refuses over the
  engine-wire rather than adding an RPC.
- **axum is in `control-plane/worker`'s dependency closure**, transitively via
  `opentelemetry-otlp → tonic → axum`, even though that crate serves no HTTP.
  It adds nothing to `worker-bin`, which already reached the same target via
  `engine-wire → arrow-flight → tonic`, and no Postgres, sqlx, or tower-http
  entered. Splitting the instrument definitions from the exporter into separate
  crates is the remedy if the control-plane tree's closure ever becomes a
  constraint.
- **Histogram bucket boundaries are the SDK defaults.** No explicit view is
  configured, so duration histograms use the default boundaries, which are not
  tuned for loom's latency profile.
