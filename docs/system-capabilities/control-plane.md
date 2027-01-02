# Control plane capabilities

The control plane is loom's shared metadata brain: the `src/control-plane/` crates
(`core` traits + domain types, `memory` fake, `postgres` adapter, `testkit`
contracts, and a generic `worker`) that hold the job queue, the Iceberg mirror
catalog, the ontology, ACL policy, auth credentials, and lineage events as
loom-owned schemas of one Postgres database. Every concern is a backend-agnostic
trait exercised by one contract suite against both the in-memory fake and real
Postgres, so services program against `core` and tests get a faithful fake. This
document describes what those concerns can do today, the guarantees they carry,
and the design decisions behind them.

_As of 49167301._

## The concern library, transactions, and hardening

The library ships the five original concerns — queue, catalog, ontology, ACL,
lineage — as ports and adapters, each with a contract test run against the memory
fake and a hermetic Postgres fixture, plus `auth` and, most recently,
`transforms` (see **Transforms**) added later. Transforms layers named
`TransformDef`s and durable `TransformRun` records over the existing
queue-driven job payloads, memory + postgres + testkit like every other
concern; a run's success is folded into the existing commit story rather than
reported separately — `TableTx::mark_run_succeeded` rides inside the same
transaction that stages a transform's output files and emits its lineage
event, so the run record and the data it produced become visible atomically.
The cross-concern transaction seam is the headline property:
`ControlPlane::begin` opens a `Tx` on which operations commit together or roll
back together, so a snapshot commit and the downstream job it enqueues (or the
lineage event it emits) are atomic — no lost work, no orphan jobs. A decision
record keeps the `Tx` seam deliberately flat rather than growing a nested
transaction-composition API; wider composition is tracked as a deferred idea.
The seam is also honest at compile time about capability (#340): `Tx` carries
only the backend-neutral unit of work (`enqueue`/`emit`/`commit`/`rollback`),
while the table-format staging surface (`create_table`/`append_files`/
`replace_files`/`compact_files`) lives on `TableTx: Tx`, reached via
`TableControlPlane::begin_table()` — so `PgTx` (which carries no table-format
writer) implements plain `Tx` with no runtime "not supported" stubs, and only
the Iceberg and memory planes offer staging.

That guarantee is contract-tested, not assumed. The deterministic
`tx_isolation_contract` pins open-transaction invisibility (an uncommitted
`enqueue` + `emit` is invisible to the autocommit read path, then wholly visible
on commit) and rollback invisibility on both adapters (#14), and the memory
adapter's `Tx::commit` — originally two separate critical sections — was made
genuinely atomic across queue, lineage, and catalog by holding all locks in one
consistent-order critical section and validating fallible checks before any
mutation (#112).

The error model is a `#[non_exhaustive]` `ControlPlaneError` with distinct
`NotFound`, `Conflict` (uniqueness/optimistic-concurrency races — both ACL
adapters raise it), `Unauthorized` (originally a documented reservation, now
produced by the auth middleware), `Validation`, `Serialization`, and `Backend`
variants; the identity-hardening pass that reserved these seams also documented
the OpenLineage `DatasetRef` convention (#16). Cross-adapter reference
validation was closed as a defect: `Acl::grant`, `Acl::set_policy` (Type
targets), and `Ontology::define_action` all reject a non-existent ontology type
with `Validation`, identically on both adapters, pinned by an
`existence_validation_contract` (#149); catalog-table references deliberately
remain unvalidated for now.

The adapters themselves went through a hardening pass: both were split into
per-concern modules mirroring `core`; list reads follow one cursor + limit
pagination convention (#22); every concern's trait methods carry a
`#[tracing::instrument]` span; and the postgres adapter's SQL is compile-time
checked via sqlx `query!` macros against a committed `.sqlx` offline cache,
whose freshness is enforced by a fixture-backed test that re-describes every
cached query against the live schema.

## Queue and worker

The queue is a Postgres-backed, graphile_worker-shaped job queue: `SELECT … FOR
UPDATE SKIP LOCKED` claims plus `LISTEN`/`NOTIFY` wakeups, exposed through a
`Queue` trait with a typed job envelope over opaque JSON payloads, per-job
priority, and delayed eligibility (`run_at`). Lifecycle is deliberately lean:
`complete` deletes the row; `fail` is caller-driven via `RetryPolicy` —
`Retry { delay }` reschedules, `Abandon` retains a terminal `failed` row for
inspection. There is no `max_attempts` column by design: retry is caller policy,
and the `attempts` counter exists for observability and caller-computed backoff.
Because the queue never declares a job terminal on its own, that responsibility
falls entirely on the handler — a handler that retries a deterministic refusal
occupies a slot at the capped backoff interval forever.
`worker::handler::classify_wire_failure` is the single place the five
queue-driven wire-job kinds (`flush`, `gc`, `sweep_orphans`,
`build_vector_index`, `stream_consolidate`) make that call, keying off the
returned `ControlPlaneError`'s class rather than its message (#704); the
two outcomes are logged at different severities — an abandon is
`tracing::error!` (terminal: the queue will never run that job again), a
retry stays `tracing::warn!`. The abandon message deliberately stops there:
`finish_job` is kind-agnostic, and what follows an abandon is per-kind and
sometimes opposite — a flush leaves its byte-trigger armed and stops
auto-flushing until an operator intervenes (see
[stream.md](stream.md)'s flush-recovery note), whereas a `stream_mv` abandon
marks its run `failed`, which clears the debounce gate so the next source
commit enqueues a fresh job unaided.
A `queue_concurrency_contract` (N workers racing over M jobs, each claimed
exactly once) pins the SKIP LOCKED semantics on both adapters.

The generic `Worker` runs the dequeue → handle → complete/fail loop with
`LISTEN`/`NOTIFY` low-latency wakeups, a polling fallback bounding the wait when
a notification is missed, and graceful shutdown via a `CancellationToken`.
Robustness against the two classic failure modes is built in: the worker leases
its in-flight job and heartbeats it at a third of the lease interval, so a
handler outliving the lock timeout is no longer reclaimed and double-executed
(#13); and handlers are wrapped in `catch_unwind`, so a panicking handler fails
its job `Abandon` instead of poisoning the loop.

The queue also owns a **schedule surface** for recurring maintenance jobs: a
`queue.schedule` row `(name, kind, payload, cron, next_run_at)` names a cron
schedule that enqueues a `(kind, payload)` job on each firing. `define_job_schedule`
validates the shape (`validate_job_schedule`: a valid 5-field UTC cron, a kind in
`SCHEDULABLE_JOB_KINDS` — today `gc_table` / `compact_table` / `sweep_orphans`,
deliberately narrower than `KNOWN_JOB_KINDS` since transform kinds must go through the
run ledger — and a
payload that decodes as that kind's typed body) and derives `next_run_at`; a redefine
resets the clock. `fire_due_job_schedules(now, limit)` folds the claim-advance and the
deduped enqueue into **one transaction** (`SELECT … FOR UPDATE SKIP LOCKED` over due
rows, per-row `next_run_at` advance, then `pg_insert_if_absent`), so each firing is
**exactly-once** — never skipped, never double-fired by concurrent callers — and an
identical still-`available` job suppresses the insert while the schedule still advances
(no pile-up when cadence outpaces the queue). It is the operator-cadence complement to
the event-driven compaction auto-trigger; the engine scheduler loop fires it on the
same tick as transform schedules (see [engine.md](engine.md)). The admin HTTP surface
is three routes under `require_admin` (`src/services/runtime/src/admin.rs`,
OpenAPI-annotated): `POST /admin/schedules` (201; 400 on a bad cron, an unschedulable
kind, an undecodable payload, or — a define-time catalog-existence check stricter than
the manual enqueue endpoints — a payload naming a table absent from the mirror), `GET
/admin/schedules` (200, each row's `next_run_at` as RFC3339 UTC), and `DELETE
/admin/schedules/{name}` (204, or 404 unknown). A `gc_table` / `compact_table` /
`sweep_orphans` schedule is proven end to end — cron fire → deduped enqueue → zero-pool
worker drain (`handle_gc` / `handle_compact` / `handle_sweep_orphans`) over the engine
wire — by `worker/tests/scheduled_maintenance_e2e.rs`. The sweep's grace filter holds an
unreferenced object only while it is **strictly younger** than the grace age
(`modified_ms > cutoff_ms`); an object whose age has reached exactly `grace` is sweepable,
so under a zero grace a just-written file (mtime ≤ now) is deterministically deletable and
only a future-dated mtime is held.

## Catalog and the Iceberg mirror

The catalog concern is a read-only MVCC view over the active table-format
catalog: snapshots are catalog-global, monotonic ids; tables, files, and columns
are versioned by `begin`/`end` snapshot ranges, so every read is "this table *at*
that snapshot". The Iceberg adapter populates the mirror; loom reads it. The
delete contract makes drops part of that MVCC story: dropping a table end-caps
its rows, so it remains time-travellable up to the drop snapshot while reads at
or after the drop return `NotFound` — exercised on both adapters, with the
postgres side driving a real catalog `DROP` (#15).

Compaction exists at two layers. The library primitive — `Tx::compact_files`
plus a `compact_table` service function — coalesces a table's sub-threshold
Parquet files into fewer size-targeted files, preserving the exact row set and
time travel, adjusting stats by delta, and rejecting a concurrent-compaction
race with `Conflict`. On top of it rides the queue-driven job (#192): an
operator `POST /tables/{schema}/{table}/compact` enqueues a `compact_table` job;
a zero-pool worker (no Postgres in its dependency closure) lists the live file
set over an `EngineControl::ListFiles` RPC, streams the small files from the
engine over Arrow Flight, rewrites them coalesced with DataFusion, and commits
the swap over `EngineControl::CompactTable` — the engine owns the Postgres/
Iceberg commit, the worker owns compute, and bulk data never rides in an RPC
request/response. A raced compaction gets `Conflict`, a bounded worker retry,
and converges to a clean no-op; compacted files get fresh row-ids (a recorded
assumption to revisit if row-level deletes land).

A CDC table's `__changelog` is itself eligible for this job (#480): the
auto-trigger's guard still skips a declared log/CDC **base** table and any
**shadow-flagged** table (their own consolidation/flush triggers own that
data), but no longer excludes the changelog's own table id. Compacting one
writes one coalesced file set **per `loom_bucket` group** — the worker
partitions the fetched batches by bucket before writing, so every output file
stays single-bucket — and unions all groups' files into the caller's single
`compact_table` commit, so the whole compaction lands at one snapshot. That
commit is `register_files(WriteMode::Compact)` → `EndCapIntent::Reframing`:
rows return to the live set at the same `(loom_bucket, loom_offset)`, in the
same transaction and at the same snapshot, so nothing leaves the live set and
the MV read-position floor is bypassed deliberately rather than consulted
(`guard_end_cap`'s `Reframing` arm returns immediately). The subscribe/tail
feed and any other reader resolve changelog rows purely by
`(loom_bucket, loom_offset)`, so a resumable cursor spans the rewrite
untouched. Single-bucket outputs also keep each file's `loom_bucket`/
`loom_offset` min/max bound exact, tighter than a flushed file's — flush does
not partition by bucket, so a flushed file's bound is a looser, cross-bucket
one — which tightens (never loosens) the `PruningPredicate` a DataFusion scan
over the changelog table builds from per-file stats. That is a scan-efficiency
and forward-safety property, not a GC or MV-bootstrap precision requirement:
`mv_floor` and `mv_bootstrap` key their readers on `stream_table.table_id`,
which a changelog's own table id never populates — only `changelog_table_id`
on its **base**'s row does — so neither can reach a changelog table at all.

Changelog eligibility surfaces two consequences worth recording rather than
assuming. First, small-file amplification: a changelog with *B* live buckets
compacts down to *B* small files (one per bucket group), so the very next
flush's commit sees *B*+1 live small files; once *B* is at or above
`LOOM_COMPACT_TRIGGER_FILES` − 1, every subsequent flush re-enqueues a full
changelog rewrite. Compaction's own commit cannot re-enqueue itself — it goes
through the `register_files(WriteMode::Compact)` / `staged_compacts` path,
which the trigger's `maybe_enqueue_compact` never reaches — so this is a
standing per-flush cost at a high bucket count, not a loop; #478 (incremental/
watermarked compaction output) is the deferred mitigation. Second, a newly
reachable eligibility combination: `write_inline_delta` sets `has_shadow` on
the CDC **base** on every update, while the changelog's own table id is never
shadow-flagged — so a changelog can now be eligible for compaction at the same
time its base has a pending consolidation. That combination is sound
(`consolidate_table`'s CDC arm never touches the changelog — it is the
append-only log, retained by `gc_table`, not consolidation — and the
changelog is itself append-only), but it is a new concurrent-job shape that
did not previously exist.

Two correctness items round the area out. `SqlCatalog::execute`'s auto-commit
branch used to discard its commit `Result`, returning success for a write that
may not have persisted; it now commits only after a successful statement and
propagates commit failure (#239). And garbage collection covers dropped tables:
`gc_table` resolves every dropped incarnation of a `(schema, name)` — not just
the live table — reclaims their aged-out Parquet under the same retention
horizon, and once a drop snapshot ages past the horizon physically drops the
`inline_<tid>` table and deletes the mirror rows, gated on full reclaim so
nothing time-travellable vanishes. GC's reclaim of a **micro-batch MV source**
is additionally bounded by the **MV read-position floor** — `mv_floor`
(`postgres/src/mv_floor.rs`), the per-bucket `min(next_offset)` over
`stream.mv_watermark` across every MV registered against the source (an absent
watermark row, including a registered-but-never-run MV, floors that bucket at
`0`) — so a lagging MV's end-capped bytes are held rather than destroyed while it
is behind, and the hold is counted (`GcSummary.held_by_mv_floor`) and logged with
the laggard's name. The escape hatch is `Transforms::delete_transform`, which
deletes the MV's watermark rows in the same transaction as the def (a testkit
contract certifies both the postgres adapter and the memory fake). That GC tier is
**byte-retention defense plus a reusable primitive, not hole-freedom** — GC only
reclaims end-capped rows, which an MV's current-snapshot delta already cannot see.
The paths that **end-cap** unread offsets are where a hole is created, and they
call `mv_floor` themselves now (#443): all five mirror end-cap primitives
(`end_cap_files_by_path`, `end_cap_live_data_files`, `mark_dropped`,
`end_cap_live_inline_rows`, `end_cap_inline_rows_by_id`) require an explicit
**`EndCapIntent`** — `Reframing` (rows re-projected at the same `(bucket, offset)`:
flush, plain compaction — no consult), `Removing` (the default; offsets leave the
live set, so `guard_end_cap` refuses a blocked removal with the stable prefix
`mv-floor refuses end-cap:`), or `Destroying { reason }` (the catalog drop —
bypassed on purpose, logged). Three write-path refusals (a stream-table overwrite,
a typed UPDATE/DELETE against a declared log table, and a micro-batch MV over a CDC
source — the last guarded at both registration and declaration) are what actually
remove the lossy paths; the seam is the type-level constraint future retention
paths inherit. Full account: engine's **GC** and **end-cap seam** sections.

GC also now records what it has physically destroyed, not just what it destroys.
`iceberg_mirror.table.reclaimed_through` (migration `0045`) is a per-**incarnation**
watermark — the highest `end_snapshot` GC has reclaimed for that `table_id` — bumped
inside `reclaim_live`/`reclaim_dropped` in the SAME transaction as the deletes it
records (both the data-file and inline tiers feed it via
`victims.max_end.max(inline_max_end)`), so it can never observe a delete GC has not
yet committed and can never lag a commit that has. It is deliberately
**monotone**: `bump_reclaimed_through` takes a `greatest(reclaimed_through, $2)`, so
a run that reclaims nothing can never lower it. Before this, reclaimed-ness was
recorded nowhere — every predicate had to be computed off *surviving* mirror rows,
which is what forced query-api's time-travel retention guard to fall back to a
table-independent `at < H` proxy (see [query-api.md](query-api.md) → *Time-travel
reads*). The migration backfills existing tables to the current snapshot tip rather
than `0`, since GC may already have run against them and "nothing of mine has been
reclaimed" is a claim the migration cannot make; a fresh table starts at `0` and
gets full precision immediately. `Catalog::snapshot_intact(table, at, horizon)` is
the read-side consumer: a two-clause conjunction (the watermark above, plus a
surviving-row eligibility check) that lets a below-horizon read of a table whose
visible rows were never end-capped serve instead of refusing unconditionally.

Concurrent first-writes to a brand-new table are race-safe: `ensure_table` —
the SELECT-live-then-INSERT that materializes the `iceberg_mirror.table` row for
a `(namespace, name)` — wraps its INSERT in a SAVEPOINT, so when two writers
race the `iceberg_table_one_live_idx` partial unique index the loser rolls back
and re-SELECTs the winner's now-committed row, returning the same `table_id`
instead of surfacing a raw `23505` (#388). Under READ COMMITTED the losing
INSERT blocks until the winner commits, so exactly one live row is guaranteed to
be found. `ensure_table` must run inside the caller's transaction; every
production write path already does.

Per-column Parquet-footer statistics have **one reader** in the tree. The merge —
typed min/max folded across every row group, plus null counts and compressed sizes —
lives in `//src/parquet-stats` (`parquet_stats::column_stats`), a leaf crate over
`parquet` and `core` alone, and both the mirror's landing/commit path
(`iceberg_stats::column_stats_from_parquet`) and the DataFusion write path
(`datafusion_io::write::file_stats_from_bytes`) call it (#570). The two had been
hand-copied while the tree carried two parquet majors and the `Statistics` enum was a
distinct type in each; the arrow-58 converge removed that split, and the copies are now
collapsed. It takes already-parsed `ParquetMetaData` rather than bytes, so it is
infallible and each caller keeps its own reader construction and error type. A
cross-crate equivalence test asserts the two entry points return identical
`ColumnStat`s for the same buffer, and `parquet_stats` is now the single file a future
parquet major bump has to touch.

A commit can lose a race against a concurrent `DROP`/recreate of its own target
table (#701): a write that resolved `table` before the drop, and is still retrying
when the recreate lands, would otherwise project its files under the wrong
incarnation with no error. Iceberg's own commit cannot catch this on its own —
`fast_append` does emit a `TableRequirement::UuidMatch`, and `TableCommit::apply`
does check it, but `Transaction::do_commit` reloads the table and rebases its base
onto the reload *before* generating requirements, so the requirement is derived
from the recreated table and passes. The fix is a witness pinned outside every
retry loop: `CommitExtras::expect_table` carries an optional `TableWitness`
(`metadata_uuid`, the Iceberg metadata UUID the write first loaded; `mirror_table_id`,
the `iceberg_mirror.table.table_id` a stream write already staged offset allocation
under). `stage_commit` compares `metadata_uuid` against the freshly-reloaded table
*before* `commit.apply`, so a lost write stages no metadata — though on the batch path
`append_batches_with_extras` has already run `write_parquet`, so a refused write does
leave its data files orphaned in object storage for the orphan sweep to reclaim;
`commit_mirror_in_tx` compares
`mirror_table_id` against the id `write_mirror`'s `ensure_table` just re-resolved by
name — necessarily *after* the projection, which is safe only because every caller
rolls the commit tx back on a non-conflict error. Either refusal is a terminal
`iceberg::ErrorKind::PreconditionFailed` naming `TABLE_IDENTITY_LOST_PREFIX`
("table identity lost:"), deliberately never `.with_retryable(true)`: every retry
loop above this point — iceberg's own `Transaction::do_commit`, `iceberg_writer`'s
`commit_append_with_retry`, the stream path's own attempt loop, and the queue
worker's `RetryPolicy` — reloads the table before re-staging, so a retryable
refusal would just rebase onto the recreated table and commit the very write
being refused. `commit_error` maps it to a typed `Conflict`, normalizing the
message to start at the prefix (the vendored `iceberg::Error`'s `Display` would
otherwise prepend its internal `ErrorKind` name); ingest's `IngestError::into_api`
renders a `Conflict` as a **400 echoing the message verbatim**, so that normalization
is load-bearing, not cosmetic.

`append_batches_with_extras` and `append_batches_on_tx` default the witness from
the `&Table` they are handed — `.or_else`, so a caller that already pinned one is
never clobbered — which covers every commit that goes through those writer
primitives, and therefore `land`. `land_parquet_stream` cannot rely on that
default: it owns its own attempt loop and reloads the table each retry, so it
pins `metadata_uuid` from a binding taken *before* the loop starts, and passes
`mirror_table_id` explicitly once its first attempt has allocated an offset run.
The bare `Catalog::update_table` seam (`SqlCatalog::update_table` calling
`do_update_table(commit, CommitExtras::default())`) bypasses that default
entirely and carries no witness at all — harmless today because its only
callers are the fixture harness and tests, not production code, but a trap for
a future caller that reaches it directly instead of through the writer
primitives. There is **no drop-side change**: `mark_dropped`'s deliberate MV-floor bypass
(`EndCapIntent::Destroying`, logged as `"catalog drop"`) is untouched — an operator
drop still end-caps the mirror unconditionally, whether or not a racing write is
in flight; the witness is what makes that race a clean refusal instead of silent
corruption.

## Catalog views

A **view** is a first-class virtual dataset — a named row/column subset of one
physical base table — sharing the `(schema, name)` namespace with physical
tables, so it binds and grants exactly like one (`ObjectType.table`,
`PolicyTarget::Table`): subsets of one physical dataset now get independent
permission scopes without row duplication (the prior workaround was
dataset-partition-per-scope, e.g. `grimoire-kg-agenda`) (#438). `ViewDef`
carries `view`/`base` refs, an optional `RowFilter` `predicate` (naming BASE
columns directly, `None` = all rows), and an optional `columns` projection
(`None` = all columns). `Catalog` grows `define_view`/`drop_view`/`get_view`/
`list_views` — defaulted no-ops on the trait (a catalog that doesn't support
views degrades gracefully) — backed by the memory fake and a dedicated
postgres `dataset_view.view` store (migration 0044).

`define_view` is **create-only**: an existing view or a name colliding with a
live physical table is `Conflict`; the base must be a **physical** table (no
view-over-view in v1 — `[[fut-view-nesting]]`) or `NotFound`; and the shape is
validated by the shared, pure `validate_view_shape` (a view cannot name itself
as base, a predicate/projection column must exist in the base schema, the
projection must be non-empty and duplicate-free) before anything is
persisted. A successful define emits a base→view lineage edge
(`view_definition_event`, `VIEW_DEFINITION_KIND = "view-definition"`, same
input/output orientation as the type→table binding edge) **atomically** with
the `dataset_view.view` insert — one Postgres transaction. Dropping the
**base** table is guarded: `mark_dropped` refuses (`Conflict`, naming every
dependent view) while any view still resolves to it, so a base can never be
dropped out from under a live view — the caller must `drop_view` the
dependents first. The namespace is guarded in the create direction too:
`ensure_table` refuses (`Conflict`) to mint a physical mirror table under a
name that is a catalog view, so a land/write can never create a table that a
view definition would immediately shadow.

Every catalog read that takes a `TableRef` (`current_snapshot`,
`snapshot_as_of`, `files`, `schema`) transparently delegates a view ref to its
base — a private `fetch_view` lookup resolves the ref before the read runs,
so `bind`, `get_dataset`, and every existing catalog consumer work over a view
name **unchanged**; `schema` additionally narrows the returned columns to the
view's declared projection when one is set. A `catalog_view_contract` in
`testkit` certifies the define/collision/base-physical/shape-validation/
lineage-edge/drop-protection/delegation behavior identically on both the
memory fake and the postgres adapter.

## Ontology and typed writes (actions)

The ontology concern is loom's user-facing typed model: object types with a
logical property vocabulary deliberately decoupled from physical column types,
links between types (FK- and join-table-backed), derived properties, and the
binding from a type to its backing Iceberg table via `Ontology::resolve`.
Actions are enumerable as well as fetchable: `Ontology::list_actions` returns
every defined action in one name-ordered page on all three implementors
(memory, postgres, and the engine-wire `WireOntology` via the `ListActions`
RPC), feeding the generated per-action API docs (#344). Link and action
definitions are also deletable (`delete_link` by the `(name, from)` key,
`delete_action` with steps/params/assignments cascading) — idempotent,
definitions-only removals; physical columns and join tables are untouched, and
a queued job naming a deleted action fails at resolve time exactly like any
unknown action (#346). A `delete_link` that a **derived property still names**
is refused with a `Conflict` (409 at `DELETE /admin/links/{from}/{name}`,
listing the referring derived-property names), since removing the link would
silently strand that derived column from every reader; drop the derived
property from the referring types first (#398). **Type mutation is deliberately narrower:** redefining
a type via the `define_type` upsert (HTTP: `POST /admin/models`) is the
documented update path — it clears and re-inserts properties with no schema-
evolution guard — and type *deletion* stays deferred (`#fut-ontology-type-delete`:
ACL grants/policies reference types with no FK, inbound links do not cascade,
and data migration is an open ARCHITECTURE question). The catalog concern
gained its first enumeration too: `Catalog::list_tables` returns the live
mirror tables, `(schema, name)`-ordered (#346).
Authoring is validated at define time rather than failing at read time (#176):
the `bind` conformance seam validates each derived property's link, target,
aggregation column, and result type, and a sibling `bind_link` checks that a
link's declared physical backing columns actually exist in the catalog schema —
keeping the `Ontology` trait itself decoupled from the catalog. Define-time
chain validation was deliberately dropped as subsumed: once every link is
column-validated and endpoint-typed, any chain of defined links is structurally
sound by construction, and ad-hoc multi-hop query paths correctly stay a
read-time 400. The raw `define_type` upsert (`POST /admin/models`), which
bypasses the `bind` seam above, now **best-effort checks a resolvable derived
property's aggregate column** at define time: when the property's link and
target type are defined, a *declared* target property named by the `agg` column
must have a type applicable to the aggregation — numeric for `Sum`/`Avg`, ordered
for `Min`/`Max` — else a `Validation` 400. The check is deliberately catalog-
decoupled: a derived aggregate may read a target-TABLE column the type doesn't
declare as a property (a type may declare a subset of its table's columns), so a
column absent from the declared properties is SKIPPED here and left to the ingest
`bind` seam's catalog-aware check; likewise an unresolvable link or not-yet-defined
target defers (the read path keeps omitting a missing link), so a type carrying a
derived property can still be defined before its link/target exist (#398).

Every declarable ontology entity carries an optional human-readable
`description`: object types, properties, links, actions, action params, derived
properties, and vector indexes. It is a nullable `text` column on each of the
seven `ontology.*` tables (migration `0047`), written by the `define_*` upsert
and hydrated on every `get`/`list`, so a redefine that omits the description
**clears** it — the same replace-not-merge semantics as the rest of a type. The
field is pure annotation: nothing in the engine plans or executes on it; it feeds
the read surfaces below and is the substrate for a future ontology-browsing UI
and schema search. It costs nothing on the engine-wire — the ontology structs
cross that boundary as serde-JSON strings, and the field's `#[serde(default,
skip_serializing_if)]` means an old payload decodes to `None` and a `None`
re-encodes byte-identically, so no `.proto` changed. Descriptions are **set**
through the admin write path (`POST /admin/models` for the type/properties/derived
properties and the vector-index route; `POST /admin/links` and `POST /admin/actions`
accept them for free, deserializing a `LinkDef`/`ActionDef` directly) and **read**
on `GET /ontology/types/{name}` (type, properties, links) and in the generated
OpenAPI document (type schema, property schemas, action and link operations) — a
described `long` property combines its prose with the wire-encoding note it
already carried. Derived-property and vector-index descriptions persist but have
no read surface yet (`#road-ontology-derived-index-read-surface`).

Actions are the governed write path. Part 1 delivered named `ActionDef`s invoked
via `POST /actions/{name}` — the first live `Action::Write` enforcement — as an
insert-only typed write validated against the type contract; invoke-time
conformance was then hardened so every parameter must name a property of a
compatible logical type and every required property must be covered, surfacing a
structured misconfiguration error instead of an opaque insert failure (#106).
Update and delete followed (#208): an `ActionKind` discriminator
(`Insert`/`Update`/`Delete`) extends the surface to identity-targeted mutations —
`Update` locates the object by its declared identity column, applies the
caller-supplied field delta, and recommits; `Delete` removes it — initially via
whole-table copy-on-write, with two-layer governance (the coarse `Action::Write`
check plus fine-grained column/row-filter enforcement on the affected row) and
vector-bearing types rejected. The scalability slice (#331) makes those
mutations O(change) instead of O(table) for identity-bearing types: a
`loom_tombstone` column extends the inline tier to identity-keyed version and
tombstone rows, the engine read path switches from additive `UNION ALL` to
identity-dedup merge-on-read (running below the governed layer, so ACL is
unaffected), and the read→commit window is closed by a per-identity CAS — the
delta commits only if no newer version of that identity appeared, aborting into
a bounded retry. Identity-less types keep whole-table COW.

Two declarative layers govern what an action may write. Model constraints
(#265) add an all-optional `PropertyConstraints { range, length, pattern,
one_of }` to `PropertyDef` — type-tied, with mismatched or invalid-regex
constraints rejected at `define_type` — enforced by a pure `core` validator on
both write paths (the typed-insert action and the ingest land gate), returning
aggregated violations as a 422. Param→property mapping (#269) breaks the
original 1:1 name matching: `ParamDef` gains `binds` (rename) and `ActionDef`
gains constant assignments, a property resolving to its bound param, else its
constant, else unset, with generalized define-time conformance (no double-bind,
required coverage via param-or-constant) — and the resolved row still flows
through the unchanged ACL and constraint gates.

Multi-object/multi-step actions (#343) turn an `ActionDef` into an ordered
`steps: Vec<ActionStep>` committed in one transaction. A single-step, bind-less
action is byte-compatible with the flat pre-steps shape (serde emits the legacy
JSON; it dispatches to the unchanged single-object `run_insert`/`run_mutate`, so
inline tiering is preserved), while a multi-step action routes through
`run_multi_step`: it resolves + governs (coarse `Action::Write` + fine ACL +
constraints) **every** step before **any** write, threading a step-binding
environment so a later step's `AssignmentSource::StepRef { bind, prop }` reads an
earlier step's just-resolved identity (`orderId = @order.id`) — define-time
rejects forward/self/unbound refs, a ref to a non-property of the bound step's
target, and (a lost-update guard) an Update/Delete step whose target table
another step also writes. The resolved per-step rows are staged through one
atomic engine seam — `write_steps` (a wire RPC to the engine's
`iceberg_landing::write_steps`) that opens one `pool.begin()`, allocates one
snapshot, registers each step's files (Insert→append, Update/Delete→whole-table
copy-on-write `replace_files`, which end-caps both the file and inline tiers,
including an empty-rows delete-to-truncate), emits one action-level
`LineageEvent` whose `outputs` list every step's target, and commits once — so
any step's failure rolls the whole action back with no partial object graph ever
visible. Persisted in normalized per-step tables (`action_step` +
step-ordinal-keyed `action_param`/`action_assignment`). How-to (defining +
invoking, single- and multi-step): [`guides/actions.md`](../guides/actions.md).

## ACL

The ACL concern stores and serves policy; it never enforces. Subjects hold
roles; roles hold coarse grants powering `Acl::check` and fine-grained policies
powering `policies_for`; the query layer folds a policy's `RowFilter` into a
DataFusion `Expr` and projects out masked or denied columns — the control plane
never interprets a filter. The decision model is deny-wins: grants carry an
`Effect`, and a deny anywhere in the subject's effective-role closure overrides
any allow. Policies support row filters (a `Compare`/`And`/`Or`/`Not` predicate
tree) and column masking (`mask_columns`, a read-render concept deliberately
ignored on writes). Policies are action-scoped — keyed on `(role, action,
target)` — so a role's read and write policies are independent rows, and
clearing one leaves the other intact. The management surface (#346) makes the
role model fully administrable: `list_grants` returns a role's coarse grant rows
as `Grant {action, target, effect}` values (decoded via the shared
`PolicyTarget::from_key_parts` inverse of `key_parts`, with `FromStr` on
`Action`/`Effect`), `roles_of` lists a subject's direct memberships, and
`delete_role` removes a role with every reference cascading by schema
(memberships, grants, policies, inheritance edges — migrations 0003/0007/0011).

Roles form an inheritance DAG: a role transitively receives the grants and
policies of the roles it inherits, resolved by a recursive-CTE closure at
decision time, with the DAG invariant enforced at edge-insert time. That cycle
check is atomic (#125): existence check, recursive-CTE cycle check, and edge
insert run in one transaction under a transaction-scoped advisory lock, so two
racing opposite-edge inserts serialize and the loser gets `Conflict` — pinned by
a fixture-backed concurrency test.

Write enforcement is live in `run_action` (#72): a pure `write_filter` evaluator
with SQL three-valued logic rejects an insert that sets a denied column or
produces a row failing the policy's row filter — fail-closed, so an UNKNOWN
comparison denies, with multi-policy row filters ANDed and deny-column sets
unioned. The resulting 403 carries a caller-scoped structured body (#146):
`{error: "write_denied", reason: "column"|"row_filter", column?}` names the
offending caller-supplied column and the column-vs-row-filter distinction while
keeping the predicate, policy id, and role server-side.

## Auth

Auth is the sixth concern, mirroring the others' store-don't-interpret split —
and since #340 it is reachable through the facade like the other five
(`ControlPlane::auth()`, delegated by the Iceberg and wire planes to their
Postgres backing), so a holder of `Arc<dyn ControlPlane>` no longer needs the
concrete adapter to authenticate. In substance:
the trait persists Argon2 PHC password verifiers and opaque server-side sessions
but performs no cryptography — hashing, verification, and token minting live in
the service layer. `POST /auth/login` exchanges username + password for a bearer
session token of which only the SHA-256 is stored; verification is
constant-time with a dummy hash on unknown usernames; and a shared
`service_runtime` middleware resolves the bearer to a *verified* `SubjectId`,
rejecting absent/invalid/expired tokens with 401 — the first producer of
`ControlPlaneError::Unauthorized`, replacing the previously self-asserted
`X-Loom-Subject` header while ACL `check` runs unchanged on the verified subject
(#195). Sessions are opaque and server-side rather than JWTs, chosen for
immediate revocability and zero key management.

Machine identity is separate from human identity (#271): a distinct
`service_account` entity (no password credential, but a `SubjectId` so ACL
governs it uniformly) carries API tokens in their own table with mandatory TTL —
no immortal tokens; rotation is overlapping mint-then-revoke, capped by config —
revocation is soft for audit, the plaintext is shown exactly once, and the
middleware resolves session-or-service-token through one `resolve_bearer` path.

Administration is layered on top. Admin-gated user provisioning (#272) adds
create (initial password + bundled starting roles, sequenced
`create_user` → `define_subject` → `assign_role`, idempotent and retry-safe),
list, and disable/enable — disable immediately revokes the user's sessions,
blocks login, and is honored by session resolution as defense in depth. The
password lifecycle (#326) adds self-service change (verify current, revoke all
*other* sessions), admin reset (no current-password check, revoke *all*
sessions), and store-backed account lockout — configurable threshold, window,
and auto-unlocking duration, surviving restarts and preserving the
no-enumeration login failure. First-admin bootstrap is a one-time, out-of-band
`loom create-admin` host CLI that seeds and seals the instance in one
transaction — a one-way `Uninitialized→Sealed` state machine with no in-app
unseal — and the resulting admin is a normal identity holding the reserved
`admin` role, not a standing ACL-bypass superuser: the `/admin/*` gate checks
`Acl::has_role` fail-closed, and the admin reads data only via explicit
self-grant. A backend fault behind any fail-closed arm is now logged
server-side via `tracing::error!`, with every status and body byte unchanged
(#599): the admin gate's 403 when `has_role` errors, `error_response`'s
bodyless 500, the service-account `ensure_admin` 403, the password-hashing
500s, a stored password verifier that fails to parse (a corrupt PHC locks an
account out silently), and the fourteen bare-status 500 arms in `auth.rs` —
including `require_auth`, the gate every authenticated request passes, and the
login path — which now route through a shared `bare_status` helper so the log
is structural rather than a per-call-site chore.

The admin-gated HTTP surface closed its remaining coarse-only gaps (issue
#363, PR #374). Fine-grained policy authoring — previously only reachable
through `Acl::set_policy` directly — is now `POST|GET|DELETE
/admin/roles/{role}/policies`: the request body carries a `RowFilter` in its
domain serde shape (`{"Compare": {"property", "op", "value"}}`, `And`/`Or`/
`Not`) plus `deny_columns`/`mask_columns`, and every write runs through the
shared `check_policy_write` validator (unknown target type, unknown
row-filter property, or a caller-predicate-only operator all reject as 400
before the policy is persisted); the list route rides the new
`Acl::list_policies` read-back (mirroring `list_grants`'s role-scoped,
`(action, target)`-ordered page) so a policy is readable immediately after it
is written. One honesty note: **Table-target policies are stored for the
deferred external SQL wire but enforced by nothing yet** — today's governed
reads load policies by `Type` target only, so only Type-target policies
affect what a reader sees. Coarse grants gained the same target flexibility the fine-grained
side already had: `GrantReq` now accepts `type` **xor** `table`, so a role can
be granted `Read`/`Write` directly on a physical `TableRef` — not just an
ontology type — which unblocks pre-authorizing a landing table before its
ontology binding exists (the workaround #361 needed). `POST /admin/models`
also grew two authoring dimensions in the same request: aggregate-over-link
**derived properties** (the `derived` array, matching `Ontology`'s existing
`DerivedPropertyDef` bind validation) and per-property **`constraints`**
(`range`/`length`/`pattern`/`one_of`, the same `PropertyConstraints` the
typed-insert and land gates enforce) can now be declared over HTTP in one
call, instead of requiring a follow-up direct-adapter call. Vector indexes
join the declarative-authoring surface too: `POST|GET
/admin/models/{type}/vector-indexes` declares and lists named
`VectorIndexDef`s (kind/metric/params) the same way the direct `Ontology`
trait always could — declaring still does not build the index (see
`vector-search.md`). Both adapters now answer an **unknown object type**
identically: `define_vector_index` probes `object_type_exists` first and
returns `NotFound` (→ the documented 404) rather than the postgres adapter's
old misleading `Validation`/400 "type has no property" message (#387).

Secrets held in memory are redacted at the type level (#549). A
`control_plane_core::Redacted<T>` newtype renders `<redacted>` for `Debug` —
never a type name, length, or hash prefix, since a length is itself a hint — and
yields its inner value only through an explicit `.expose()`, which is the
grep-able audit point for where a secret escapes. It carries no `Display`, no
`Deref`, and no serde impls, so there is no implicit path back to the plaintext.
Four fields are wrapped: both Argon2 PHC verifiers (`NewUser::password_phc`,
`PasswordCredential::password_phc`); `service_runtime::DbConfig::password`, the
plaintext Postgres password read from `LOOM_DB_PASSWORD` and reachable through
the `Debug` on the enclosing `Config`; and — the credential itself, not a hash,
so at equal or higher severity — `store_config::S3Backend::secret_access_key`,
the S3/MinIO secret key read from `AWS_SECRET_ACCESS_KEY` and reachable through
`Debug` on the enclosing `ObjectStoreConfig`/`Config`. The two accessors that
hand the same secrets back are wrapped for the same reason, since a naked
return is the same hazard one indirection away: `Auth::password_phc_for_subject`
yields a `Redacted<String>`, and so does `DbConfig::pg_url`, whose
`postgres://` DSN interpolates the password in clear and is the string an
operator is most likely to log when a connection fails. The guarantee is
asserted on the containing structs, not only on the wrapper, so a future
`#[derive(Debug)]` field cannot silently regress it. One mirror type is
deliberately left unwrapped: `control_plane_postgres`'s vendored
`iceberg_sql_catalog::s3_storage::S3Settings` carries the same secret but
derives `Serialize`/`Deserialize` (it round-trips through the `typetag::serde`
`StorageFactory`/`Storage` traits), and `Redacted` has no serde impls by
design — wrapping it would break the vendored trait, not close a leak.

Those exposures were latent — nothing formatted the structs. One live leak was
found and closed alongside it, and — since it was the only field a per-site
`skip()` was protecting and the discipline proved asymmetric across the two
adapters (deleting `skip(new_phc)` from one adapter left the whole suite green,
because the only regression test covered the other) — closed at the type level
rather than by convention: `Auth::update_password` took the raw Argon2 verifier
as a plain `&str` argument, and both implementations were annotated
`#[tracing::instrument(skip(self, new_phc))]` to keep `tracing` from recording
it as a span field at `debug` level on every password change. The trait method
now takes `new_phc: &Redacted<String>`, both adapters expose it only at the
sqlx bind / struct-field write site, and the `skip(new_phc)` is gone from both
— the span now records `new_phc=<redacted>` via the wrapper's `Debug`, so the
guarantee is carried by the type and cannot regress in one adapter without a
change to the shared trait breaking both at once. A regression test asserts on
span *creation* (`FmtSpan::NEW`) rather than on events — an event-only capture
passes vacuously here, because the method emits no event of its own.

## Transforms

The transforms concern gives loom's existing queue-driven transform jobs a
named, durable identity: a `TransformDef` (upsert define/list/get/idempotent
delete) names a reusable `Physical`- or `Typed`-bodied transform, and every
execution — defined or ad-hoc — becomes a `TransformRun` whose `run_id`
doubles as the lineage `run_id` and whose `body` is frozen at submit time, so
redefinition or deletion never rewrites a run's history. `TransformDef.schedule`
is live too: a 5-field UTC cron expression, validated at define time (croner)
so an invalid expression is rejected as `Validation` rather than discovered at
fire time, carrying a derived `next_run_at` that the engine's scheduler loop
advances by calling `claim_due_schedules` — an atomic claim-and-advance
(`SELECT ... FOR UPDATE SKIP LOCKED` plus the next-occurrence update, one
transaction) that keeps concurrent engines from double-claiming a due
definition and skips, rather than double-fires, an occurrence whose claimed
run fails to submit. Redefining a schedule resets the clock: `next_run_at` is
recomputed from the redefinition time, not the original definition's cadence.

Slice 3 (`road-transform-data-triggers`, PR #373) makes `TransformDef.on_input_commit`
live: a def marked `on_input_commit` fires a fresh `TransformRun` whenever a
commit writes new data to one of its resolved inputs, with no polling. The
resolution and cycle-detection logic is backend-neutral core: `TriggerNode`
resolves a def's body (physical tables directly, typed inputs/output via an
ontology-name → `TableRef` map) to its physical io, and
`validate_no_trigger_cycle` runs Kahn's algorithm over the edge set ("Y reads
X's resolved output") so a firing cycle is named and rejected — both adapters
call it inside `define_transform`, over the *complete* data-triggered set
(existing defs plus the one being defined), turning a cycle into a `Validation`
400 before the def is persisted. Postgres serializes concurrent defines under
`pg_advisory_xact_lock` in the same transaction as the upsert, so two racing
defines can never each see the other absent and jointly commit a cycle; the
memory adapter gets the same atomicity from its existing transforms lock. The
new `Transforms::data_triggered_defs` method returns every `on_input_commit`
def, name-ordered — the commit-seam matcher's candidate set.

The commit-seam hook itself — `pg_fire_data_triggers` on postgres, mirrored
inside `MemoryTx::commit` on the fake — runs inside every commit transaction
that writes genuinely new data: `IcebergTx::commit`, inline append, inline
delta write, multi-step writes, and overwrite/truncate call it directly; the
Parquet/additive landing paths reach it through a new `CommitExtras.data_trigger_tables`
field (applied in `apply_commit_extras`, migration 0033 adds the
`run_queued_by_transform` partial index its debounce probe uses). Compaction
and the inline-flush end-cap leave that field empty (or skip the hook) —
data-preserving rewrites carry no new rows and must never re-fire. For each
candidate def whose resolved inputs intersect the committed tables, the hook
locks the def row `FOR UPDATE` in name order (serializing the debounce
check against a concurrent commit, deadlock-free), re-decodes the body under
that lock (so the enqueued run freezes whatever body is live at the locked
instant, not a stale read), and debounces: an existing `Queued` run of that
def suppresses a new one (at-most-one-pending), while a `Running` run does
not — a follow-up run may still queue. The committing run itself (if any) is
excluded from firing even if data-triggered and reading its own output
(self-trigger suppression, defense in depth against a post-define ontology
rebind). An undecodable def body is skipped with a `tracing::warn!` rather
than failing the commit — a poisoned admin artifact must not break unrelated
ingest or transform commits.

Full behavior, including the `Queued → Running → Succeeded | Failed` state
machine and the eight-route admin HTTP surface, is documented in
[transform.md](transform.md).

## Lineage

Lineage is loom's provenance record: every snapshot-producing run emits an
OpenLineage-shaped event with its input and output datasets, keyed by
`DatasetRef` — OpenLineage's own `{namespace, name}` identity, deliberately
decoupled from `TableRef`/`TypeName` so one graph spans physical tables,
ontology types, and external datasets. Lineage stores and serves provenance; it
enforces nothing. Emission is atomic with the write it describes (#123): action
writes route through loom's snapshot-commit primitive so the row and its
`LineageEvent` commit in one Postgres transaction, and `run_action` surfaces its
`run_id` on the `X-Loom-Run-Id` response header.

The read surface is a real graph, not one hop (#263): `upstream`/`downstream`
take a `depth` parameter (default 1, hard-capped at `LINEAGE_MAX_DEPTH`)
implemented as a depth-bounded `WITH RECURSIVE` CTE whose `UNION` set semantics
double as the cycle guard, so re-run cycles terminate; the memory fake mirrors
it with a visited-set BFS. All three reads honor the cursor + limit pagination
convention with stable ordering, and pagination composes with the closure (the
CTE materializes the deduped set, the outer select windows it). That capability
is exposed over HTTP (#286): three authenticated `GET` routes in query-api —
per-dataset `upstream`/`downstream` with `depth`, and per-run events — returning
paginated JSON, OpenAPI-annotated.

A fourth read, `Lineage::runs_for` (#616), lists the distinct runs that *touched*
a dataset — one `RunSummary` per run (the latest matched event's time and type,
plus the input/output `RunRole`), newest-first and keyset-paginated over the same
`lineage.event ⋈ lineage.event_dataset` join (postgres, keyed on the run's max
`event_id`) / append-only event-vec scan (memory, keyed on emit index), certified
identical on both adapters by `lineage_runs_for_contract`. It is exposed as
`GET /lineage/datasets/{ns}/{name}/runs`, **seed-gated by `DatasetVisibility`**:
a denied or unknown dataset returns an empty page, never a 404 — the same
non-oracle convention the closure reads use, and sound because a per-dataset run
summary discloses nothing about the other datasets a run touched. It powers the
Catalog drawer's **History** tab (see [ui.md](ui.md)).

Naming and layering were bridged so the graph is navigable and governable. The
dataset naming bridge (#291) is a postgres-free `lineage-naming` crate providing
the OpenLineage-conformant mapping from a loom `TableRef`/`TypeName` to
`{namespace, name}` and a total reverse `resolve` into
`ResolvedDataset::{Table, Type, Unresolvable, External}` — external datasets are
first-class, not rejected, while a ref under a loom-owned namespace (logical or
this deployment's storage `site_namespace`) whose name fails to parse resolves to
`Unresolvable` so consumers can fail closed rather than default-allow it (#337).
The type↔table layer join (#292) emits a binding edge at bind
time connecting a type-named lineage node to its backing table node, so typed
and physical provenance read as one graph rather than two disjoint layers.

Lineage reads are ACL-filtered least-disclosure (#321): a query-api
`LineageVisibility` filter drives the closure one hop at a time, gating each
frontier node through the naming bridge to a `PolicyTarget` and `Acl::check`.
The semantics are cut-not-skip (a denied intermediate is dropped *and* not
expanded, so nodes reachable only through it are never discovered), seed-gated
(an unreadable seed yields an empty page — denied is indistinguishable from
unknown), and redact-within for events (denied refs are dropped from
`inputs`/`outputs` while the envelope and cursor stay intact, and the opaque
event `payload` is gated all-or-nothing — served verbatim only when every typed
ref was readable, else nulled, so free-form dataset names in it cannot leak past
the redaction applied to the typed refs (#337)). External refs default-allow,
but a ref under any loom-owned namespace — logical *or* the deployment's storage
`site_namespace` — that fails to resolve is `Unresolvable` and fail-closed:
denied *and* cut (#337). The visible set is assembled before windowing — a pure
function of `(seed,
depth, subject)` — so pagination stays complete with no short pages, and a scan
cap bounds the ACL fan-out with a 422. `core` stays subject-free; the governance
lives entirely in the service layer.

## Known gaps

- `#road-action-computed-assignments` — expression-valued action properties (bounded pure grammar), spec'd not built
- `#road-auth-comprehensive` — build-vs-adopt decision for a fuller identity layer
- `#fut-lineage-stitching` — run-grouped lifecycle stitching of events
- `#fut-openlineage-validation` — validate emitted OpenLineage payloads
- `#fut-lineage-events-page-hydration` — hydrate only kept rows in paginated `events_for`
- `#fut-lineage-datasetref-validation` — validate lineage `DatasetRef`s at emit
- `#fut-storage-derived-lineage-emit` — emit canonical storage-derived dataset names
- `#fut-lineage-filter-batch-resolve` — batch/CTE-pushdown of the governed lineage closure
- `#fut-view-nesting` — view-over-view (a view's base must be physical in v1)
- `#fut-view-sql-derived` — arbitrary-SQL (join/aggregate) read-only views
- `#fut-view-predicate-projection-guard` — reject at `define_view` time a view whose projection excludes its own predicate column
- `#fut-compaction-incremental` — incremental (append-delta) compaction output
- `#fut-compaction-auto-trigger` — automatic compaction triggering
- `#fut-fgac-subject-attribute` — fine-grained subject-attribute access control
- `#road-ontology-derived-index-read-surface` — surface derived-property and vector-index descriptions on reads
- `#fut-cow-inline-shadow` — remaining scalable-COW slices (tombstone-aware consolidation)
- `#fut-cow-file-granular` — file-granular copy-on-write
- `#fut-cow-identity-change` — identity-change / upsert mutations
- `#fut-ontology-versioning` — ontology versioning
- `#fut-ontology-migrations` — migrations for ontology changes
- `#fut-model-constraint-uniqueness` — cross-row uniqueness constraint
- `#fut-bloom-filter-index-blob` — bloom-filter index blob to accelerate uniqueness
- `#fut-model-constraint-backfill` — retroactive constraint validation / backfill
- `#fut-ontology-semantic-descriptions` — semantic description fields across the ontology
- `#fut-breakglass-godmode` — break-glass / quorum god-mode
- `#fut-engine-wire-role-rpcs` — `gov_has_role`/`gov_list_roles` engine-wire RPCs
- `#fut-auth-totp-mfa` — TOTP/OTP second factor
- `#fut-auth-passkeys` — passkeys (WebAuthn)
- `#fut-auth-saml` — SAML bridge
- `#fut-auth-admin-capability` — first-class auth-admin ACL capability
- `#fut-auth-token-scoping` — service-token scoping
- `#fut-auth-acl-provisioning-tx` — atomic cross-concern auth+ACL provisioning
- `#fut-auth-email-reset` — email password reset + verification
- `#fut-auth-login-rate-limit` — per-IP login rate-limiting
- `#fut-auth-password-policy` — forced rotation + strength policy
- `#fut-auth-session-refresh` — session refresh / sliding expiry
- `#fut-multi-tenancy` — tenant_id partitioning
- `#fut-wider-tx-composition` — wider `Tx` composition
- `#fut-metrics-crate` — metrics counters and histograms
- `#fut-mirror-only-commit-witness` — `land_additive`/`write_steps`/`IcebergTx::commit` (`CommitTransform`, compaction)/`overwrite_truncate` carry no pointer CAS and no `TableWitness`; need a mirror-row generation lock, a prerequisite of a future drop-dataset feature.
- `#fut-drop-no-recreate-window` — the witness only catches drop-then-*recreate*; a land that resolved its `table_id` before a drop with no recreate can still write rows under an end-capped id (inferred, not traced with a reproducing test).
- `#fut-inline-only-table-drop` — a table with a mirror row but no Iceberg pointer (inline-only) cannot be dropped at all; the witness is pointer-keyed and has nothing to say about that case.
- `#fut-flush-witness-attempt-zero` — the flush loop (`iceberg_flush.rs`, untouched — owned by #703) reloads its tables inside its own retry loop, so the uuid half re-pins per attempt and only guards attempt 0, while `append_batches_on_tx`'s default `mirror_table_id: None` makes the mirror half a no-op for flush; the bare `Catalog::update_table` seam carries no witness at all (fixture-seeder only, no production caller). Consequence: on the flush path the refusal is not terminal — `iceberg_flush.rs` wraps it with `backend(e)` rather than `commit_error`, so it surfaces as `Backend`, which `src/services/worker/src/handler.rs` retries; a lost-identity flush is therefore re-driven, reloads, re-pins against the recreated table and can eventually commit under it, rather than failing terminally the way the rest of this section claims.
