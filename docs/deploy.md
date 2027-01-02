# Deploying loom (images + Helm chart)

This is loom's packaging: reproducible OCI images for the three service
binaries and a Helm chart that runs them on Kubernetes, plus a standalone
single-binary `loom` for environments without a cluster (see *Single-binary
`loom`* below). The image/Helm build
rules come from [`jomcgi/homelab`](https://github.com/jomcgi/homelab/tree/main/buck2),
consumed as a **git external cell** (`homelab`) rather than vendored or
submoduled — buck2 fetches the pinned commit automatically (see *Build rules*
below). The deployable targets live in their own `deploy//` buck2 cell
(deliberately off the normal `//src` CI sweep — see below).

_Capabilities as of 436e7bd7._

## What ships

| Component | buck2 target | Image / artifact |
| --- | --- | --- |
| ingest service | `deploy//images/ingest:image` | `ghcr.io/weave-hand/loom-ingest` |
| query-api service | `deploy//images/query-api:image` | `ghcr.io/weave-hand/loom-query-api` |
| engine service | `deploy//images/engine:image` | `ghcr.io/weave-hand/loom-engine` |
| worker | `deploy//images/worker:image` | `ghcr.io/weave-hand/loom-worker` |
| Helm chart | `deploy//chart:chart` | `oci://ghcr.io/weave-hand/charts/loom` |
| standalone binary | `//src/services/standalone:loom` | not published (build locally) |

Each image is the buck2-built Rust binary (`x86_64-unknown-linux-gnu`, glibc)
layered onto a minimal apko/Wolfi base carrying just `glibc` + `libgcc` +
CA certs. query-api is a pure wire client over the engine's Arrow Flight
service, so it bundles no analytics engine and needs no extra runtime libs.
Its image also carries the wasm UI bundle at `/usr/share/loom/ui`; the chart
serves it from the query-api container by default (`ui.enabled`, `LOOM_UI_DIR`
as the router's static fallback), and `ui.apiBase` mounts a config.js override
for path-prefix or detached serving;
the **engine** ships as its own image and runs as a **sidecar container in the
query-api pod**, sharing a Unix socket (`engine.socketPath` on an emptyDir,
wired via `LOOM_ENGINE_SOCKET`). All containers run as
non-root (uid 65532) with the binary at the image entrypoint. Package versions
are pinned in the committed `apko.lock.json`; refresh with `apko lock apko.yaml`
when an `apko.yaml` changes (buck2 can fetch the pinned tool:
`buck2 run homelab//buck2/bin:apko -- lock apko.yaml`). A lockfile embeds a
checksum of its own `apko.yaml`, so locks are **not** interchangeable between
images even when the package sets match — generate, never copy.

### The worker (#449)

The **worker** drains the job queue — `flush_table`, `gc_table`, `compact_table`,
`sweep_orphans`, `transform`, `typed-transform`, `stream_consolidate`,
`stream_mv`, `build_vector_index`. Nothing else does: without one running, those
jobs are enqueued and accumulate forever, so transform, compaction, GC and
micro-batch MVs never happen. It reaches the engine **only over a pod-local Unix
socket**, so it must always be co-located with an engine.

Both deploy paths run one:

- **Chart** — a `loom-worker` Deployment carrying its **own engine sidecar** over
  a shared `engine-sock` emptyDir; structurally the query-api pod minus the HTTP
  surface. `worker.replicas` is therefore independent of `queryApi.replicas`, and
  transform/compaction compute stays out of the serving pod. Like query-api it is
  co-scheduled onto ingest's node by default so it can mount the ReadWriteOnce
  object-store PVC (override `worker.affinity` with an RWX class, or use S3).
- **Standalone `loom`** — composed **in-process** as a task in the same runtime,
  dialing the composite's internal engine socket after engine-ready.

The worker container carries **no database credentials**: it is a zero-pool wire
client and the engine owns Postgres (only the sidecar gets `LOOM_DB_*`). It does
need `LOOM_WAREHOUSE_URI` explicitly even in the default file:// mode — unlike the
pooled services it has no `Config`/`LOOM_DATA_PATH` fallback — which the chart
supplies via the worker-only `loom.workerWarehouseEnv` helper.

The worker and the engine sidecar now **do** have probes. Both gained an admin
listener (`LOOM_ADMIN_ADDR`, serving `GET /healthz` + `GET /readyz` and nothing
else), so the chart gives them `httpGet` readiness/liveness probes where
previously they had none — the image being binary-only had ruled out an `exec`
probe and they exposed no port to `tcpSocket`. Because the engine runs as a
sidecar in **both** the query-api pod and the worker pod, and containers in a pod
share a network namespace, its admin port is `9091` against its pod-mates' `9090`
and its containerPort is named `engine-admin` (port names are unique pod-wide).

ingest and query-api have been `httpGet` on `/livez` + `/readyz` since #694 (see
*Health probes* below), not `tcpSocket`.

## Observability

Metrics are **off by default**. Setting `observability.otlpEndpoint` renders
`LOOM_OTLP_ENDPOINT` (plus `LOOM_OTLP_INTERVAL_MS`) onto the four service
containers and, because the chart's default-deny policy blocks all egress, also
renders an **`allow-otlp` NetworkPolicy** on `observability.otlpPort` (default
4317). Without that hole the exporter would reach nothing and — since export
failures are logged and otherwise ignored — say almost nothing about it.

The migrations Job deliberately gets neither the admin port nor the exporter: it
runs the ingest image as a one-shot migrator that returns before serving.

See [system-capabilities/observability.md](system-capabilities/observability.md)
for the metric set, the cardinality contract, and the `LOOM_*` knobs.

## Images: build & push manually

```sh
# Build an image tar locally (no registry):
buck2 build deploy//images/ingest:image

# Push to ghcr at one or more runtime tags (crane must be authed: see below):
buck2 run deploy//images/ingest:image.push -- 0.1.0 latest
```

`:image.info` exposes the content digest (`OciImageInfo`) so the chart can
digest-pin the deployed image rather than chase a mutable tag.

Auth for `crane`/`helm` push (CI does this automatically):

```sh
echo "$GHCR_TOKEN" | buck2 run homelab//buck2/bin:crane -- auth login ghcr.io -u <user> --password-stdin
echo "$GHCR_TOKEN" | buck2 run homelab//buck2/bin:helm  -- registry login ghcr.io -u <user> --password-stdin
```

## Helm chart

```sh
# Lint / render with the standalone helm (or via buck2):
buck2 build deploy//chart:chart.lint
helm template loom deploy/chart/chart

# Package + push (version comes from Chart.yaml; images digest-pinned in values):
buck2 run deploy//chart:chart.push
```

### Prerequisites in the target cluster

- **CloudNativePG operator + CRDs** (`postgresql.cnpg.io/v1`) when
  `postgres.enabled=true` (default). The chart creates a CNPG `Cluster`; CNPG
  generates the `<release>-loom-pg-app` secret the services read.
- **Gateway API CRDs** (`gateway.networking.k8s.io/v1`) only if you enable the
  optional `HTTPRoute` (`gateway.enabled=true`).
- A **StorageClass** for the shared object-store PVC. loom does not choose one
  (`objectStore.storageClassName: ""` uses the cluster default).

### Object store and schema migrations (#273)

Both concerns landed with the deploy-hardening slice (#273), which closed the
demo→deployable gap: a fresh `helm install` yields a working loom with no
out-of-band schema step, and the warehouse can live on S3/MinIO instead of a
single-node PVC.

- **Schema migrations** are applied automatically per `migrations.mode`:
  `job` (default) runs a hook Job (the ingest image with `LOOM_MIGRATE=apply`),
  isolating DDL rights to a one-shot pod. On a **fresh install** it runs
  `post-install` — the bundled CNPG cluster and its secret are created in the main
  phase, so the migrate Job runs after them and its entrypoint retries the connect
  (~2 min) until Postgres is accepting connections; `helm install` blocks on the
  Job, so it returns only once the schema is applied. On an **upgrade** it runs
  `pre-upgrade` — the database already exists, so migrations land before the new
  Deployment pods roll (clean ordering for additive changes). `onBoot` sets
  `LOOM_DB_MIGRATE_ON_BOOT=true` on the service containers so each pod migrates at
  startup (sqlx's advisory lock serialises concurrent replicas); `external` applies
  neither, for operators who manage the schema themselves. Under `onBoot`, the
  service containers' migration window is covered by the `startupProbe` boot
  budget described in *Health probes* below, not by the steady-state liveness
  cadence. The migrations are **baked into every binary** at compile time
  (`sqlx::migrate!` — no migrations on disk to mount), so any loom image,
  including the standalone `loom` binary, can act as the one-shot migrator via
  `LOOM_MIGRATE=apply`. **Under GitOps (ArgoCD), use `onBoot`, not the default
  `job`:** the migrate hook Job becomes an ArgoCD PostSync hook that only fires
  once the Application is Healthy, but the service pods cannot become Healthy
  without the schema — a deadlock. `onBoot` migrates at pod startup and
  sidesteps it (the advisory lock still serialises replicas).
- **Object store — local PVC (default) or S3/MinIO.** By default the services use a
  `LocalFileSystem` warehouse at `LOOM_DATA_PATH`, backed by one PVC that ingest
  writes, that the worker also writes (compaction and transform output), and
  that every pod reads — no mount is `readOnly`. With the default
  `ReadWriteOnce` the chart co-schedules both query-api and the worker onto
  ingest's node (a default `podAffinity` on each) so every pod can mount it. For
  multi-node spread either supply an RWX `objectStore.storageClassName` and
  override `queryApi.affinity` / `worker.affinity`, or set
  `objectStore.s3.enabled=true` to point the warehouse at S3/MinIO — that drops
  the PVC and the co-scheduling affinity, sets the S3 config env on all five
  containers, and opens a NetworkPolicy egress to the endpoint
  (`objectStore.s3.port`). Credentials come from a referenced secret
  (`objectStore.s3.credentialsSecret`).

### Security posture (defaults)

- **Default-deny NetworkPolicy** over all loom pods: no ingress at all; egress
  only to DNS and the in-cluster Postgres. Extend via `networkPolicy.extra*`.
- **No external ingress** until you opt in with `gateway.enabled=true`, which
  attaches an `HTTPRoute` to an existing parent Gateway *and* opens the single
  matching ingress NetworkPolicy rule. The `gatewayClassName` lives on the
  Gateway object (cluster-managed), not the route.
- **Transport security: TLS terminates at the edge (#673).** loom's binaries
  serve **plain HTTP** — no listener in any binary terminates TLS, and there is
  no server-side TLS configuration anywhere in the tree. (rustls *is* linked
  into every image, but only as an S3/MinIO **client** stack — `tonic` is built
  with no TLS feature at all, so the serving side cannot be configured for it
  even by accident.) Terminate at the Gateway, or at any reverse proxy in front
  of it: the listener holding the certificate lives on the parent `Gateway`
  object, outside this chart — the same split as `gatewayClassName`. This is
  the **decided** posture, not a gap. There is no in-cluster loom-to-loom TCP
  hop to protect either: the engine is a unix-socket sidecar in both the
  query-api pod and the worker pod
  (`templates/query-api.yaml` and `templates/worker.yaml` wire
  `LOOM_ENGINE_SOCKET`), so every loom-to-loom call is a pod-local socket.
  Internal mTLS becomes a question only if #576 moves the engine onto TCP, and
  that issue owns it. The one hop the Gateway admits — gateway namespace → the
  selected service's HTTP port — **is itself plaintext**; what protects it is
  the default-deny NetworkPolicy and the cluster network, not TLS. Reach for a
  service mesh if that is not acceptable in your cluster.
- **The Gateway does not front every plaintext listener.** `LOOM_ADMIN_ADDR`
  renders as `0.0.0.0:<adminPort>` on all five containers — ingest, query-api
  and its engine sidecar, the worker and its engine sidecar. The route admits
  exactly one component on exactly one port, so **none** of those five admin
  ports is behind it: every one of them is protected by the default-deny
  NetworkPolicy and nothing else. They serve only `/healthz` + `/readyz`, so
  the exposure is small, but terminating TLS in front of the routed service
  port has not covered them. Two further query-api listeners are plaintext when
  enabled, and the chart exposes neither (no value, no containerPort — the
  operator sets the raw env var): the governed Arrow Flight export
  (`LOOM_FLIGHT_BIND_ADDR`, whose TLS story is tracked separately by #505) and
  the external Flight SQL wire (`LOOM_SQL_WIRE_BIND_ADDR`). Put a terminator in
  front of those too.
- **Metrics egress is plaintext as well.** When `observability.otlpEndpoint` is
  set, the push is **plaintext gRPC** to the collector port the `allow-otlp`
  NetworkPolicy opens (off by default — see *Observability* above); loom's
  `opentelemetry-otlp` build carries `grpc-tonic` with no TLS feature, so there
  is no `https://` option to offer.
- **Hardened containers**: `runAsNonRoot`, `readOnlyRootFilesystem`, all
  capabilities dropped, `seccompProfile: RuntimeDefault`,
  `automountServiceAccountToken: false`. A writable `emptyDir` is mounted at
  `/tmp` (with `workingDir`/`HOME`/`TMPDIR` pointed there) as the only writable
  scratch space.

### Key values

See [`deploy/chart/chart/values.yaml`](../deploy/chart/chart/values.yaml) for
the full set; the notable knobs:

| Value | Default | Purpose |
| --- | --- | --- |
| `postgres.enabled` | `true` | Bundle CNPG, or use `postgres.external.existingSecret`. |
| `objectStore.storageClassName` | `""` | StorageClass for the data PVC (deployer's choice). |
| `objectStore.accessModes` | `[ReadWriteOnce]` | Set `[ReadWriteMany]` for multi-pod. |
| `networkPolicy.enabled` | `true` | Default-deny on/off. |
| `gateway.enabled` | `false` | Attach an HTTPRoute to a parent Gateway. |
| `gateway.parentRef.name` | `""` | Existing Gateway to route through. |
| `ui.enabled` | `true` | Serve the bundled web UI from query-api (`LOOM_UI_DIR`). |
| `ui.apiBase` | `""` | config.js override: API prefix when served behind a rewriting route. |
| `startupProbe.failureThreshold` | `60` | Boot budget before the kubelet gives up: `5s × this` (see *Startup probe*). |

## Configuration model

All binaries (chart-deployed and standalone) share one typed, validated config
seam (#202): operational tuning knobs (inline/flush byte limits, Parquet write
tuning, worker poll/backoff, serving page limit, DB pool `max_connections`)
live in per-domain structs and resolve as three overlaid layers, **defaults <
file < env**:

1. **Defaults** — each struct's `Default` (the documented constants).
2. **Config file** — if `LOOM_CONFIG_FILE` points at a path, the **JSON**
   document there (e.g. a mounted ConfigMap value) is deserialized over the
   defaults; partial documents are valid, omitted keys keep their defaults.
   YAML is deliberately not supported yet.
3. **Environment** — flat `LOOM_*` vars override individual keys last, so
   secrets and per-pod tuning need no file edit.

Configuration is **fail-loud**: a present-but-malformed value from either the
file or an env var aborts startup with a `ConfigError` naming the offending
key — it never silently falls back to a default (#202). The remaining ad-hoc
readers that violated this (auth session/token TTLs, engine write-path tuning,
`LOOM_ENGINE_SOCKET`, query-api's UI/CORS/Flight/export-cap vars) were swept
onto the same fail-loud env-snapshot readers (#309); the mains now boot through
one shared `service_runtime::bootstrap` path. Safety guardrails (recursion/
graph-depth caps) and domain invariants (namespaces, job kinds) stay `const`
and are deliberately not configurable.

Surfacing the tuning knobs as first-class chart `values.yaml` fields is still
open (`fut-deploy-config-values-wiring`) — today an operator sets the raw
`LOOM_*` env vars or mounts a `LOOM_CONFIG_FILE` document by hand.

## Graceful shutdown (#587, #709)

Every binary — ingest, query-api, worker, engine, and the standalone `loom`
composite — shuts down on **SIGINT and SIGTERM**, from a single definition in
the Postgres-free `loom_lifecycle` crate. All five install the handlers via
`Shutdown::install`, which registers them **synchronously at startup** —
before the binary does anything else — so a SIGTERM arriving in the first
instants of process life is caught rather than killing the process. If
registration itself fails (the signal handlers cannot be installed), the
process logs at ERROR naming the cause and degrades to draining immediately
rather than exiting silently.

What draining means is per-service:

- **ingest, query-api** — let in-flight HTTP requests complete (axum graceful
  shutdown; the serve future does not return until they finish). On these two
  only, that drain is itself held off by a pre-drain delay (below) before it
  starts.
- **worker** — finishes its in-flight job and marks it complete, releasing the
  queue lease; cancellation is observed only between jobs and while idle.
- **engine** — stops accepting new connections on its Unix-domain socket, lets
  in-flight Flight/control RPCs finish, then cancels its scheduler and
  reconcile loops via a single shared token — now on the serve-error path too,
  where it previously was not.

**The drain is two-stage on ingest and query-api.** `loom_lifecycle::Shutdown`
exposes three moments off the one signal: `signalled()` resolves the instant
SIGINT/SIGTERM lands; `draining()` resolves `LOOM_SHUTDOWN_DELAY_MS` later;
`drain_deadline()` resolves `LOOM_SHUTDOWN_DELAY_MS + LOOM_SHUTDOWN_TIMEOUT_MS`
after the signal. ingest and query-api flip `/readyz`'s `shutdown` dependency (see
*Health probes* below) at `signalled()` — the earliest honest moment — but
keep the axum listener open, still accepting connections and still answering
that 503, until `draining()`; only then does axum stop accepting, and the
drain bound that `run_bounded` enforces is gated on `drain_deadline()`, not on
the signal directly, so the pre-drain wait does not eat into the drain
budget. What the window buys is the **probe surface** staying answerable —
`/readyz` keeps reporting honestly and ingest's own requests keep being
served — not full service: the engine sidecar takes no delay of its own (see
below), so a query-api pod in its delay window answers probes and anything
not engine-backed, but its engine-backed reads fail for that whole window,
because the engine stops accepting connections the instant it is signalled.
That is not a regression from this branch — before it, those same requests
failed with connection-refused once query-api's own listener was already
gone — and it does not undermine the probe-honesty goal, which is about
`/readyz`, not about every route. **A 503 alone does not make this safe to skip:** Kubernetes removes a
Terminating pod from its Service's ready endpoints the moment it sets
`deletionTimestamp`, independently of what the readiness probe reports, and
kube-proxy/the gateway lag behind that removal by some interval of their own;
separately, the kubelet's own probe cadence (`periodSeconds: 10`, default
`failureThreshold: 3`) cannot **reliably** register three consecutive
failures — the usual way a probe flip reaches kube-proxy — inside a 30 s
termination grace period in time (three failures at a 10 s cadence plus up to
one period of phase offset can land as late as 20-30 s in) — and even when it
does, the EndpointSlice write and kube-proxy reprogramming follow after that.
The delay exists to cover routing lag
behind an already-independent removal, not to buy the probe time to fire.

| Variable | Applies to | Default | Purpose |
| --- | --- | --- | --- |
| `LOOM_SHUTDOWN_DELAY_MS` | ingest and query-api only | `0` | Holds the drain off for this long after the signal, so the listener keeps accepting — and `/readyz` keeps answering an honest 503 rather than refusing the connection — while routing catches up. Zero by default in both binaries; only the chart raises it. |
| `LOOM_SHUTDOWN_TIMEOUT_MS` | the four service binaries (ingest, query-api, worker, engine) only | `20000` | Bounds how long a signalled process waits for its drain to finish before exiting anyway, measured from the **end of the pre-drain delay** (signal + delay + this bound) rather than from the signal itself; on worker/engine, which take no delay, the two are the same instant. When it fires, the process logs at ERROR (`graceful shutdown timed out; exiting with work still in flight`, now naming both `delay_ms` and `timeout_ms`) and exits cleanly; a severed job's lease lapses and reclaim re-runs it. |

**worker, engine, and the standalone `loom` composite take no pre-drain
delay** — for two different reasons. Nothing routes HTTP traffic to worker
or the engine sidecar on readiness: the worker's and the engine sidecar's own
`/readyz` (served on the admin listener) answers only whether the process has
finished binding and started serving, never a dependency probe, so there is
no routing-lag window to cover. Standalone is different: it *does* serve the
real ingest and query-api routers (it is the all-in-one binary), so the same
"nothing routes to it" reasoning does not apply — its drain is instead
deliberately unbounded, which makes a pre-drain delay moot before routing lag
even enters into it. Standalone also registers **no shutdown readiness check
at all**: `spawn_ingest` passes an empty checks `Vec::new()`
and `spawn_query_api` passes only `vec![pg_ready_check(...)]` — no
`shutdown_ready_check` in either (`src/services/standalone/src/lib.rs`) — so
its `/readyz` stays a plain 200 through an entire drain. #709 is deliberately
unfixed for the composite. The **standalone `loom` binary nonetheless reads
and validates `LOOM_SHUTDOWN_DELAY_MS`** — a malformed value still fails its
startup — the same treatment it already gives `LOOM_SHUTDOWN_TIMEOUT_MS`: it
drains its own `JoinSet` and stops the embedded Postgres on shutdown, and
cutting that drain short would skip stopping the embedded Postgres, orphaning
the cluster process — worse than waiting. Both vars are therefore validated
on standalone but neither is ever applied.

The 20 s default is chosen against Kubernetes' 30 s default
`terminationGracePeriodSeconds`. The chart surfaces all three knobs as
`values.yaml` fields under `shutdown`: `delayMs` (`5000`), `timeoutMs`
(`20000`), and `terminationGracePeriodSeconds` (`30`) — the last rendered onto
every service pod's own `terminationGracePeriodSeconds` (including the
worker's, which takes no delay but still states the value explicitly, or it
would silently inherit Kubernetes' own 30 s default the day this field is
raised). A render-time `fail` in the `loom.shutdownEnv` helper rejects the
render outright if `delayMs + timeoutMs` would exceed
`terminationGracePeriodSeconds * 1000`; the shipped defaults clear that with
5 s of headroom (5000 + 20000 = 25000 ≤ 30000).

## Health probes (#694)

The two services that serve HTTP — ingest and query-api — expose a pair of
unauthenticated probe routes from a single shared definition in
`service_runtime::health_routes`, and the chart's `readinessProbe` /
`livenessProbe` are `httpGet` against them (they were `tcpSocket` on the
container port, which proved only that something had bound the socket):

- **`GET /livez`** — 200 `{"status":"ok"}`. Touches **no** dependency at all. It
  answers as long as the process is serving HTTP, so a kubelet restart is
  triggered only by a genuinely wedged process, never by a Postgres blip.
- **`GET /readyz`** — 200 `{"status":"ready"}` when every registered dependency
  round-trips, otherwise 503
  `{"status":"unready","failed":[{"dependency":"<name>","error":"<detail>"}]}`.
  A failing dependency therefore takes the pod out of its Service's endpoints
  without restarting the container.

Since #709, `/readyz` also carries a **`shutdown`** check, registered
**first** — ahead of the round-tripping dependencies below — so a draining
pod's 503 body leads with `{"dependency":"shutdown","error":"shutting
down"}`: an operator reading a 503 does not have to cross-reference the
*Graceful shutdown* section above to recognise a pod that is simply
terminating rather than unhealthy. It fails from the instant
`Shutdown::signalled()` resolves and stays failed for the rest of the drain.
Unlike `postgres`/`engine` it does no I/O and never awaits, so it cannot
itself consume any of the 1 s budget below — the worst-case timing math that
follows still counts only the dependencies that round-trip something.

The dependency set is per-service: **ingest has one** (`postgres`, a `select 1`
on its own pool); **query-api has two** (`postgres`, then `engine` — an Arrow
Flight handshake against the engine sidecar over the shared unix-domain socket,
which the engine answers from a fixed response, so it proves the engine is
serving and nothing more; it touches no Postgres and no catalog, and is *not*
the `CommandStatementQuery` round-trip a governed read takes). Each check is
bounded by
`service_runtime::READY_CHECK_TIMEOUT` (**1 second**) — the single home for the
readiness timeout, so no individual check carries one of its own — and the
checks run **sequentially with no short-circuit**, because the 503 body must
name *every* failing dependency, not just the first. The worst case for one
`/readyz` request is therefore `n_deps × 1s`: 1 s for ingest, 2 s for
query-api. Both templates set **`timeoutSeconds: 3`** to clear that product
with headroom; set it below the product and the kubelet gives up before the
handler can report which dependency is down. A test pins the 1 s constant
(`src/services/runtime/tests/health.rs`) so the chart value and the code cannot
silently drift apart.

The routes are deliberately **un-gated** — mounted as a sibling of the
authenticated plane, outside `protect`, because a kubelet carries no bearer
token — and deliberately **absent from the OpenAPI document** (each service has
a test asserting that absence): they are orchestrator infrastructure, not part
of loom's public API. One consequence drives the body format: with
`gateway.enabled=true` and the default `gateway.matchPath: /`, that prefix is
routed straight at the service port, so `/readyz` is reachable from outside the
cluster with no credentials. Every 503 `error` detail is therefore
**content-free** — each check's own failure arm returns a fixed string
(`connection check failed`, `handshake failed`), and the router's timeout arm
synthesises the only other one, `timed out after 1000ms`, which names the
budget and nothing about the dependency. The real error (which can name the
database user, host, or socket path) goes to the log at WARN, where an operator
with cluster access can read it. Do not "improve" the probe by echoing the
underlying error onto the wire.

**Upgrading the chart ahead of the images is asymmetric.** These probe paths
exist only in images at or after #694, so an operator who `helm upgrade`s to
this chart while pinning `ingest.image.tag` / `queryApi.image.tag` to an older
release gets two different failures from the same mistake. **ingest** has no
fallback route, so `/livez` is a hard 404 — but since #715 that 404 hits the
**startup probe** first, on the same path, and the kubelet suspends liveness
until it succeeds (see *Startup probe* below). The 404 is therefore retried for
the whole boot budget (`5s × startupProbe.failureThreshold`, ~5 minutes by
default) before the first restart, not Kubernetes' default liveness
`failureThreshold` of 3 at ~55 s — slower to detect, but that delay is the
accepted cost of the same gate that stops a real migration being killed
mid-boot; raise or lower `startupProbe.failureThreshold` to trade one against
the other. **query-api** images older than #710 were the dangerous half:
`web_static::with_static` installed a `fallback_service` that answered **200
with `index.html` for any unknown path**, so a pre-#710 image's `/readyz`
passed **vacuously** with Postgres down — a 200 satisfies the startup probe
exactly as it satisfied liveness, so #715 changes nothing here. Images at or
after #710 404 honestly instead. Upgrade the images and the chart together,
or pin neither.

**Also new on upgrade: with `ui.enabled`, a Postgres blip now pulls the pod out
of the Service's endpoints**, so the statically-served UI bundle goes unreachable
along with the API. Under the previous `tcpSocket` readiness probe the socket
stayed bound through a database outage and the UI kept being served (showing its
own API errors). Gating the UI on control-plane health is the requested
semantics — a Ready pod should mean a usable pod — but it is a user-visible
behaviour change: a brief database blip now takes the console offline rather than
degrading it.

**Also watch query-api's 4xx rate across this upgrade.** Every request to a
path query-api doesn't serve used to record `status=200` (the SPA fallback
serving `index.html`); since #710 it records 404 (405 for a non-GET/HEAD
method) instead. A dashboard or alert keyed on query-api's 4xx rate will step
up at deploy time — that is expected, not an incident.

**The worker and the engine sidecar do now have probes**, on their admin
listeners — see *The worker (#449)* above for why that listener is the only
thing the kubelet can reach in either container (the worker serves no API port
of its own, and the engine serves Arrow Flight plus the control plane only on
the unix socket). What is new alongside the probe paths here: query-api's own
`/readyz` *additionally* round-trips its engine sidecar over the Flight
handshake described above, so the query-api pod reads Ready only once its
sidecar answers — on top of the sidecar's own admin probes, not instead of them.

### Startup probe (#715)

All five probed containers — ingest, query-api, query-api's engine sidecar,
the worker, and the worker's engine sidecar — also carry a `startupProbe`, on
the **same** path and port as that container's own liveness probe. Until it
succeeds the kubelet suspends **both** liveness and readiness, so the
steady-state `initialDelaySeconds: 15` no longer races a slow boot.

It exists because, with `migrations.mode=onBoot`, migrations run inside
`bootstrap` → `build_pool_managed` (`src/services/runtime/src/lib.rs`)
**before** the main and admin listeners are bound. Nothing listened, so
liveness failed by connection-refused at roughly 15 s, 35 s and 55 s —
Kubernetes' default `failureThreshold` of 3 — and the kubelet restarted the
container **mid-migration**.

The budget is `periodSeconds: 5 × startupProbe.failureThreshold` (default
`60`) — **5 minutes** out of the box — polled with `timeoutSeconds: 3`,
matching ingest's and query-api's liveness probes, and deliberately more
generous than the worker's and the engine sidecars' (which set none and take
the kubelet's 1 s default). Raise it for a large schema or a slow database
rather than letting it lapse: past the budget the kubelet kills the container
mid-migration again — #715 recurring on every attempt, since each restart hands
back the same budget. That is recoverable (every loom migration is
transactional, so the dropped connection rolls the in-flight one back and
releases the advisory lock) but it never gets further, so the threshold is the
knob, not the restart. Anything that is not a whole number `1` or above — a
non-numeric value, `0`, a negative, a float, a bool — fails `helm template`
outright rather than being rejected by the API server at apply time.

**Two outer deadlines bound that budget, and neither is the chart's to set.**
`progressDeadlineSeconds` is unset on all three Deployments, so Kubernetes'
default of **600 s** applies: a `failureThreshold` much above ~110 has
`kubectl rollout status` — and ArgoCD with it — call the rollout Failed before
the budget is even spent. And the default 300 s budget is *exactly* Helm's
default `--wait` timeout of 5m0s, so an operator running
`helm upgrade --wait --atomic` can have Helm roll the release back while
migrations are still running. Raising the threshold past ~110 therefore also
means setting `progressDeadlineSeconds` on the Deployments and passing a
longer `helm --wait --timeout`.

It is rendered **unconditionally**, regardless of `migrations.mode` —
harmless when the schema is already applied (the probe passes as soon as the
listener binds, typically within one 5 s period), and it keeps the templates
uniform rather than conditional. It is not uniformly *needed*, though: **the
worker container never migrates.** The `worker` container in
`templates/worker.yaml` gets no `loom.migrateOnBootEnv` and no `LOOM_DB_*`;
only its `engine` sidecar does, because the engine owns Postgres. The worker
container binds its admin listener before the job loop runs, so the worker's
own boot is fast and its startup probe is uniformity rather than necessity —
the migration window belongs to ingest, query-api, and the two engine
sidecars.

## Release pipeline (`buildbuddy.yaml` + `.github/workflows/release.yml`)

Three independent flows, by event — the push- and PR-triggered ones are
BuildBuddy actions (`publish-images`, `dev-image`), the manual versioned release
is the GitHub Actions workflow — there is **no** auto-increment; versioned
releases are intentional.

**Merge to `main` → `edge`.** Builds both images and pushes **immutable
`sha-<short>` tags only** — there is no moving image tag. The moving channel is
the **chart**: it's published as `bleeding-edge` (a SemVer `0.0.0-edge` that
`crane` also tags `bleeding-edge`), digest-pinned to those `sha-<short>` images,
with `appVersion: sha-<short>`. So "deploy latest main" = pull the
`bleeding-edge` chart, which references exact, immutable image digests. The job
**also** publishes a versioned chart at the committed `Chart.yaml` `version` when
that version isn't already in ghcr — bump it in a PR to cut a chart release.

**`workflow_dispatch` (version `X.Y.Z`) → `release`.** Run it from the Actions
tab with a version: it validates the format, refuses if `vX.Y.Z` already exists
(no clobber), tags the current main images `X.Y.Z` + `latest`, and cuts a
`vX.Y.Z` git tag + GitHub Release.

**Pull request → `dev-image`** (same-repo branches; fork PRs are skipped for
lack of push creds). On every commit it pushes dev preview images + chart:
`…/loom-ingest:0.0.0-pr<N>.sha<short>` (plus a moving `pr-<N>` tag) and
`charts/loom:0.0.0-pr<N>.sha<short>`. These SemVer prereleases sort below real
releases. It is the `dev-image` action in `buildbuddy.yaml`; the pushed refs
are printed at the end of its log (linked from the PR's `dev-image` status).

At a glance — **images** are immutable: `sha-<short>` (every main commit),
`X.Y.Z` + `latest` (releases), `0.0.0-pr<N>.sha<short>` / `pr-<N>` (PR previews).
The **chart** is the moving deployable: `bleeding-edge` (latest main), `X.Y.Z`
(`Chart.yaml`-versioned releases), `0.0.0-pr<N>.sha<short>` (PR previews); its
`appVersion` records the app snapshot it pins.

> The `deploy//` cell is kept off the `//src` CI sweep on purpose: apko
> fetches packages over the network and builds local-only, so building it on
> every PR would force local materialization. It is exercised only by this
> release workflow (Rust binaries still compile on BuildBuddy RE).

## Single-binary `loom`

For local development, CI environments, and edge deployments where Kubernetes is
unavailable, loom ships as a self-contained single binary that boots all four
services (engine, ingest, query-api, worker) in one process with an embedded
Postgres.

### What it is

`loom` (buck2 target `//src/services/standalone:loom`, shipped in #276) runs
the engine gRPC service (tonic over a Unix-domain socket), the ingest HTTP
service, the query-api HTTP service, and a worker as concurrent tasks in one
tokio runtime, via the same library serve seams (`engine::run` /
`ingest::serve` / `query_api::serve` / `worker::runtime::run_worker`) the lean
per-service binaries use — the wiring exists once.
In embedded mode it boots the bundled Postgres distribution exactly once,
waits for the engine to be ready (an explicit readiness gate: listeners are
bound synchronously before the serve loops spawn), then opens the two HTTP
listeners. A single SIGINT or SIGTERM fans out graceful shutdown to all four
services, and the embedded Postgres is stopped cleanly (`pg_ctl stop -m fast`)
last, after its clients have drained. If any one serve task exits with an
error, the composite shuts the others down too and reports the originating
service; the embedded Postgres is stopped cleanly on **every** exit path —
clean shutdown, serve-task error, or startup failure (#278).

`loom` serves **plain HTTP** on both its listeners, so **running the single
binary directly on an untrusted network is unsupported** — put a
TLS-terminating reverse proxy in front of `LOOM_QUERY_API_BIND_ADDR` and
`LOOM_INGEST_BIND_ADDR`, the same terminate-at-the-edge posture the chart takes
(#673; see *Security posture (defaults)* above). The same goes for every
optional listener it can bind — `LOOM_ADMIN_ADDR` and the two Flight wires in
the table below are plaintext here exactly as they are under the chart.
Clients are not the limitation: the Python SDK is httpx-based and takes a base
URL, so it speaks `https://` to that proxy with certificate verification on by
default.

The binary is built the same way as the lean service images:

```sh
buck2 build //src/services/standalone:loom
```

### Embedded Postgres lifecycle

The embedded control plane is a real Postgres that loom owns end to end — the
same postgres adapter, `.sqlx` cache, and Iceberg mirror catalog as the
external-DB deploy, with no second backend:

- **Persistent cluster.** Data lives at `<LOOM_DATA_PATH>/pgdata`, the Unix
  socket at `<LOOM_DATA_PATH>/pgrun` (socket-only; no TCP port). First boot
  runs `initdb`; subsequent boots adopt the cluster in place (no re-init, data
  survives restarts). A single-owner guard fails fast if another loom already
  holds the data dir. On adopt, a **version-skew guard** (#583) compares the
  data dir's `PG_VERSION` major against the bundled binary's major
  (`postgres --version`) and refuses a mismatch with a clear
  `EmbeddedPgError::VersionMismatch { data_major, binary_major }` **before**
  any postmaster spawn — no silent data loss, no cryptic
  `database files are incompatible with server` crash. The check is major-only
  (minor differences are on-disk compatible) and fail-open (an unparseable
  major never fabricates a mismatch that would brick a working deployment).
  Hardening (#247) added `0700` perms on `pgdata`/`pgrun`
  and fast-fail readiness (a dead `postgres` child surfaces its real error
  instead of burning the readiness timeout).
- **Self-extracting distribution.** The PG binaries ride inside `loom`
  (`include_bytes!` of the pinned distribution tarball) and self-extract on
  first boot to `<LOOM_DATA_PATH>/cache/pg-<version>/` (lock-free temp-dir +
  atomic rename; reused across restarts). No `LOOM_PG_BIN_DIR` needs to be
  pre-staged. The embed lives in a gated crate, so lean service binaries do
  not carry the ~12 MB.
- **Migrations baked in.** Schema migrations are embedded at compile time via
  `sqlx::migrate!` and applied on boot — nothing to mount, and the same
  embedded migrator backs `LOOM_MIGRATE=apply` and the chart's migration Job.

### Host prerequisites

Embedded mode runs loom's own bundled Postgres, but loom embeds **only its own
artifacts** — system libraries are the deployment environment's responsibility.
The bundled `postgres`/`initdb` dynamically link `libxml2.so.2`, so the host must
provide a system libxml2 exposing that soname (package `libxml2` on
Wolfi/Debian/Ubuntu/Fedora). If it is missing, `loom` fails fast at cluster start
with a named error —

```
embedded Postgres cannot start: missing shared library libxml2.so.2. loom bundles
only its own Postgres artifacts, not system libraries — install it on the host …
```

— rather than a cryptic loader failure. Some distros ship a newer soname (Arch
provides `libxml2.so.16`, not `.so.2`); `tools/dev-up.sh` carries a dev-only shim
that symlinks the newest system `libxml2.so.*` as `libxml2.so.2`, but that is a
local bridge, not a deployment posture.

**Image posture:** no standalone `loom` OCI image exists yet (the `deploy/`
images are the external-Postgres services, which do not need libxml2). When a
`deploy//images/loom` standalone image is added, its `apko.yaml` MUST include the
Wolfi `libxml2` package so the embedded cluster can boot.

### First-admin bootstrap (`loom create-admin`)

There is **no env-driven admin auto-bootstrap** — the old
`LOOM_BOOTSTRAP_ADMIN_*` variables are gone from all binaries. The sole
admin-creation path is the out-of-band CLI subcommand:

```sh
loom create-admin --username <name>   # password read from stdin (prompt on stderr)
```

It seeds the first admin (a normal identity holding the reserved `admin`
role, not an ACL-bypass superuser) and **seals** the instance in one sequence;
a second `create-admin` against the same database is refused. Run it against
the running instance's database (`tools/dev-up.sh` does this automatically
after boot). In embedded mode `create-admin` is a client-only connection: it
needs neither the PG-binary vars (`LOOM_PG_BIN_DIR`/`LOOM_PG_LD_LIBRARY_PATH`)
nor the `LOOM_DB_*` vars — config defaults them to the embedded socket, so
`LOOM_PG_MODE=embedded` + `LOOM_DATA_PATH` is enough. A chart-level one-shot
`create-admin` Job does not exist yet (`fut-helm-create-admin-job`).

### Environment variables

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `LOOM_DATA_PATH` | yes | — | Root for Parquet/Iceberg data **and** the embedded-Postgres cache (`<path>/cache/pg-<version>/`). |
| `LOOM_ENGINE_SOCKET` | yes | — | Path to the Unix-domain socket the engine listens on and that query-api and the worker connect to (ingest has no engine dependency). |
| `LOOM_BIND_ADDR` | yes | — | Required by config parsing but **unused by `loom`** (the composite binds the two dedicated HTTP addrs below); set any value. |
| `LOOM_PG_MODE` | no | `external` | Set to `embedded` to start the bundled Postgres automatically. |
| `LOOM_QUERY_API_BIND_ADDR` | no | `0.0.0.0:8080` | TCP address for the query-api HTTP listener. |
| `LOOM_INGEST_BIND_ADDR` | no | `0.0.0.0:8081` | TCP address for the ingest HTTP listener. |
| `LOOM_FLIGHT_BIND_ADDR` | no | — | If set, also exposes query-api's governed Arrow Flight **export** service on this address — not the engine's Flight SQL surface, which is never reachable over TCP. **Plaintext**; terminate TLS in front of it. |
| `LOOM_SQL_WIRE_BIND_ADDR` | no | — | If set, also exposes query-api's external Flight SQL wire — bearer-authenticated arbitrary SQL — on this address. Also **plaintext**; terminate TLS in front of it. |
| `LOOM_PG_BIN_DIR` | no | — | Path to an external `pg_ctl`/`postgres` install. **Optional in embedded mode** — the binary self-extracts its baked-in Postgres distribution to `<LOOM_DATA_PATH>/cache/pg-<version>/` and wires it automatically. |
| `LOOM_MIGRATE` | no | — | Set to `apply` to run schema migrations and exit immediately (useful with an external/managed Postgres before starting the full process). |
| `LOOM_DB_HOST`, `LOOM_DB_PORT`, `LOOM_DB_USER`, `LOOM_DB_PASSWORD`, `LOOM_DB_NAME` | external only | — | Control-plane database connection vars. In **external** mode all five are required and are the real connection settings. In **embedded** mode they are **optional** — they default to the bundled cluster's socket (`LOOM_DB_HOST` → `<LOOM_DATA_PATH>/pgrun`, `LOOM_DB_PORT` → `5432`, `LOOM_DB_USER` → `postgres`, trust password, `LOOM_DB_NAME` → `loom`); set `LOOM_DB_NAME` to rename the database, otherwise omit them. |
| `LOOM_WAREHOUSE_URI` | no | — | Object-store warehouse URI (e.g. `s3://bucket/prefix` or a local `file://` path under `LOOM_DATA_PATH`). |

### Minimal quick-start

```sh
mkdir -p /tmp/loom-data

LOOM_PG_MODE=embedded \
LOOM_DATA_PATH=/tmp/loom-data \
LOOM_ENGINE_SOCKET=/tmp/loom-data/engine.sock \
LOOM_BIND_ADDR=0.0.0.0:0 \
./loom
```

The binary self-extracts Postgres on first run, applies schema migrations, and
starts accepting traffic on ports 8080 (query-api) and 8081 (ingest). The
extracted Postgres distribution is cached under
`/tmp/loom-data/cache/pg-<version>/` and reused on subsequent starts.

In embedded mode the `LOOM_DB_*` connection vars are optional — config defaults
them to the bundled Postgres socket (see the table above), so they are omitted
here. `LOOM_BIND_ADDR` is still required by config parsing but unused by the
composite (it binds the two dedicated HTTP addrs and talks to Postgres over its
Unix socket).

### Using an external Postgres

Set `LOOM_PG_MODE=external` (or omit it) and supply the `LOOM_DB_*` connection
variables. To apply schema migrations before starting the services:

```sh
LOOM_MIGRATE=apply \
LOOM_DB_HOST=db.example.com \
LOOM_DB_NAME=loom \
... \
./loom
```

When `LOOM_MIGRATE=apply` the process exits after migrations complete — it does
not start the HTTP listeners or the engine, making it suitable as a migration
init container.

## Known gaps

Open deploy-area items (see the GitHub issue tracker, label `area:deploy`, for
full context):

- #581 — stale `pg-<version>/` extract caches are never
  swept after a version-pin bump (bounded disk leak).
- #646 — no *automated* `pg_upgrade` story when a PG major
  bump meets an existing `pgdata`. The skew is now detected and refused with a
  clear error (#583); migrating an existing cluster across a major is still
  manual (back up + re-init, or `pg_upgrade` by hand).
- #582 — the chart has no one-shot `create-admin` Job;
  first-admin bootstrap in a Helm deploy is a manual CLI run.
- #584 — the typed tuning knobs are not surfaced
  as `values.yaml` fields; operators set raw env vars.
- #585 — `LOOM_DATA_PATH` is required even under
  an `s3://` warehouse (the chart's S3 path sets an inert value).
- #586 — S3 credentials are static-secret
  only; no cloud workload identity (IRSA / GKE WI) yet.
- #673 — **decided, not a gap:** TLS terminates at the
  edge (a Gateway or any reverse proxy) and no binary terminates it in process.
  See *Transport security* under *Security posture (defaults)* above for the
  full posture, including the plaintext listeners a Gateway does not front.
  In-process TLS on loom's own listeners is the gated follow-on, #736.
- #588 — `LOOM_CONFIG_FILE` is JSON-only; YAML authoring
  awaits a maintained YAML crate.

## Build rules (the `homelab` external cell)

The apko/oci/helm rules the `deploy//` cell loads (`@homelab//buck2/...`) are
**not** vendored or submoduled. They are consumed as a buck2 **git external
cell**: the `.buckconfig` declares

```ini
[cells]
  deploy = deploy
  homelab = homelab
[external_cells]
  homelab = git
[external_cell_homelab]
  git_origin = https://github.com/jomcgi/homelab.git
  commit_hash = <sha1>
```

and buck2 fetches that commit's tree into `buck-out` on demand. There is no
checkout to manage; `git_origin`'s repo just has to be reachable.

Two consumer-side details make the cross-cell consumption work:

- **`load()` needs the `@` prefix** — `load("@homelab//buck2/...")`, the same
  form loom uses for `@prelude//...`. A bare `homelab//...` in `load()` fails to
  parse.
- **`deploy/buck2/bin/` re-exports the rules' CLIs.** The homelab rules
  reference their tools as `//buck2/bin:<tool>`; a macro-emitted target label
  resolves in the *consuming* cell, so that becomes `deploy//buck2/bin:<tool>`.
  `deploy/buck2/bin/BUCK` aliases those names to `@homelab//buck2/bin:<tool>`. If
  the homelab rules are ever updated to reference `@homelab//buck2/bin:<tool>`
  directly, that shim can be deleted.

**Publishing a new rules version** is just pointing `commit_hash` at a newer
homelab commit (ideally a tagged release sha1 — buck2 requires a sha1, not a
branch/tag name). homelab needs no special packaging step.

Notes / alternatives:

- A git external cell fetches the whole `git_origin` repo tree at that commit.
  To keep that small, homelab can split the `buck2/` rules into a dedicated,
  public repo (keeping the top-level `buck2/` layout so the `//buck2/...` refs
  still resolve) and point `git_origin` there.
- **OCI is not an option here**: buck2 external cells are only `git` or
  `bundled` — there is no OCI-registry cell provider, so an "publish the rules to
  ghcr as an OCI artifact" flow would require an out-of-band `oras pull`/extract
  before every build, which is non-hermetic; the git external cell is the
  buck2-native path.
- `buck2 expand-external-cell homelab` materializes an editable local copy if you
  need to hack on the rules.
- **CI note:** the PR `affected` job uses `btd`/`supertd`, which parse the
  `root//...` graph themselves and cannot read external cells. Putting the
  deploy targets in their own `deploy//` cell keeps them (and the `homelab//`
  loads) out of `root//...`, so btd never has to resolve the external cell — only
  buck2 proper (the release job) builds `deploy//...`. (`.buckconfig` also sets
  `[project] ignore = _base` so a config change doesn't make btd descend into the
  job's base-commit checkout, whose nested prelude has latent errors.)
