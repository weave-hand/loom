# Stream engine capabilities

This document describes what loom's stream engine can do today: declared
append-only **log tables** and identity-bound **PK/CDC tables**, the
framing/bucketing/offset machinery both share, CDC event emission on the
mutation path, the dual (base + changelog) Iceberg table model, LastRow
compaction, the CDC-aware serving reads that keep `GET /objects` correct
across the whole write→flush→consolidate lifecycle, and materialized views as
micro-batch **standing queries** over a log source. It is distilled from the
three shipped slices' design specs and their landed commits; open work is
listed at the end.

_As of 3cd6c37e._

## Declaration: log vs. CDC, and the shared registry

A dataset opts into stream framing at write time via a `mode` query parameter,
recorded in a new `stream.stream_table` control-plane registry row keyed on
the Iceberg mirror `table_id` (`src/control-plane/postgres/src/stream.rs`).
Two flavors share one registry, distinguished by a `kind` column
(`log` | `cdc`, migration `0037_stream_table_cdc_columns.sql`):

- **Log tables** — `?mode=stream&buckets=N` on `POST /datasets/{schema}/{table}`
  (ingest). No identity requirement; appends only.
- **CDC/PK tables** — `?mode=cdc&buckets=N` on `POST /models/{type}` (the
  dataset→model bind surface). The bound type **must declare an identity
  property**, else `400` — a CDC table keys its buckets and its LastRow merge
  on that identity, and there is nothing to key without one. The identity
  column name is recorded as `bucket_key` on the registry row.

Both flavors go through one reconciliation function,
`reconcile_stream_mode` (`stream.rs:52`), driven by a `StreamDecl` enum
(`None` | `Log(n)` | `Cdc{buckets, bucket_key}`) so the inline and
direct-write Parquet paths cannot diverge. Declaration is **immutable** and
validated before any row is written:

- A requested `buckets < 1` is rejected as `Validation`, never a raw DB CHECK
  failure.
- Redeclaring an existing table with a different bucket count is a
  `Conflict`; converting a pre-existing **batch** table to `stream`/`cdc` is a
  `Validation` error (no retroactive conversion). The guard's `pre_existing`
  witness is derived from `ensure_table_witnessed`'s own return (`created:
  bool`), not from a read taken before the ensure call: `ensure_table` silently
  resolves a lost unique-index race to the WINNER's `table_id`, so a pre-read
  could call another transaction's brand-new table "not existing" and let a
  losing stream declare convert it. Both `reconcile_stream_mode` call sites
  (`iceberg_inline::inline_append`, `iceberg_landing::land_parquet_stream`) now
  derive `pre_existing` this way, so a stream declare that loses the mirror-row
  create race sees the winner's table as pre-existing and is rejected rather
  than converting it.
- **The mode claim is COMMITTED before any physical work (#623).** The
  `pre_existing` witness above makes the *mirror* decision honest, but the
  direct-write Parquet route used to pick stream-vs-batch from a read-only probe
  taken outside any transaction, and then bake that answer into the Iceberg
  **physical schema** — `ensure_iceberg_table` with `include_framing` true on the
  stream path, false on the batch path. That object-store create is not
  transactional and is never rolled back, so two racers creating the same
  brand-new table could disagree: a stream declarer that lost the mirror-row race
  was rejected, but only *after* it had already created a framing-schema'd Iceberg
  table, leaving three reserved columns under a mirror row that said batch.
  `land_parquet` now opens with `claim_stream_mode`
  (`iceberg_landing.rs`), a short transaction —
  `next_snapshot` → `ensure_table_witnessed` → `reconcile_stream_mode` → COMMIT —
  that turns the mode into committed state before the landing route does any
  physical work. Both
  routes derive their framing from that committed answer, so concurrent
  `create_table` calls agree and the create is **idempotent rather than
  divergent**. It deliberately takes no explicit advisory lock: the lock is still
  taken inside `reconcile_stream_mode`'s first-declare arm, *after* the mirror
  ensure, which keeps this transaction's ordering identical to
  `inline_append`'s (insert, then lock) — locking first would invert it and
  deadlock. A table whose mirror row already exists normally skips the claim: its
  mode is permanent (no retroactive conversion, and a declaration is never
  removed), so steady-state appends pay nothing. The one live-row case that still
  claims is a *declaration against a still-undeclared table* — the batch→stream
  conversion attempt, which must reach `reconcile_stream_mode` to be refused.
  (The claim is not literally the first physical act for a CDC declare: `land_cdc`
  creates the changelog table's Iceberg metadata before it, so a refused CDC
  declare can leave an orphan `<table>__changelog`. That one carries no mirror row,
  so it cannot reproduce the divergence above.)
  - **Accepted residue:** the claim commits even when the write that follows
    fails, and it does so on *every* first Parquet land, batch included. A failed
    first land therefore leaves a live but column-less `iceberg_mirror.table` row
    — visible to `live_tables` and so to dataset listings — where it previously
    left nothing, and the row's `begin_snapshot` now precedes its own columns and
    files. This is accepted as strictly better than the divergence it replaces — an
    empty table is inert, a framing-schema'd table under a batch mirror row is not —
    but it is a real, observable change: every other `ensure_table` call site runs in
    the same transaction as the write it accompanies, so this is the first place loom
    commits a mirror row that a later failure will not roll back.
  - **The committed mode is also what ROUTING is chosen from (#624).** `land_parquet`
    dispatches on `claim_stream_mode`'s committed answer (`iceberg_landing.rs:1032`): a
    plain batch land (`decl = None`) whose claim observes a CONCURRENT stream declaration
    now takes `land_parquet_stream` and stamps framing, where the old pre-transaction probe
    would instead have committed to `append_parquet_snapshot` — which never calls
    `reconcile_stream_mode` and never stamps framing — appending **unframed rows into a
    declared stream table**. Because the claim precedes all physical work, the re-route
    costs nothing: no rewrite, no user-visible failure, just the other branch taken. Pinned
    by `//src/control-plane/postgres:stream-batch-land-reroute`, which asserts the framing
    columns read back **out of the written Parquet** — a commit-only assertion passed under
    the old code too, with unframed rows, which was the whole bug.
- **The Parquet write is refused outright if the physical Iceberg schema disagrees with
  the write's column view (#624).** `ensure_iceberg_table` is create-if-absent and
  **no-ops on an existing table**, so the committed mode claim above makes the *mirror*
  decision honest but cannot make a table's *physical* schema honest — a table whose
  physical schema was created by something else is silently accepted. Two sources are
  reachable, both of which the tree already documents: a bare table left behind by a
  rolled-back multi-target write, and a table that diverged before the mode claim existed
  (#623). The bare-table case has **two distinct producers**, not one shared mechanism:
  `write_steps` (`iceberg_landing.rs:535`) creates every target pre-transaction but refuses
  stream targets *inside* the transaction, so there the refusal itself strands the bare
  table; `IcebergTx::commit` deliberately places its refusal *before* `ensure_iceberg_table`
  "so a refused commit creates no bare Iceberg table" (`iceberg_control_plane.rs:142`), so
  its own "a bare empty table is the only artifact if the held tx later rolls back" comment
  is about any *other* post-create failure on the held tx — never the stream refusal.
  `assert_physical_schema_agrees` (`iceberg_landing.rs:730`) closes this: it compares the
  loaded Iceberg schema's field names, in order, against the write's column view. Every
  Parquet path derives that field-id-bearing arrow schema AND runs the check through one
  shared helper, `checked_arrow_schema` (`iceberg_landing.rs:759`), so a new load-then-write
  path cannot pick up the schema without also picking up the check — called from both
  Parquet landing paths (`append_parquet_snapshot`, `land_parquet_stream`), from the
  changelog the bulk land dual-writes (`resolve_changelog_target`, #731), and from both of
  `flush_locked_cdc`'s loaded tables (the base and the
  `__changelog`: the changelog's name is *computed* (`changelog_table_ref`), not reserved,
  so its own create-if-absent adopts the same kind of bare/unframed leftover the base table
  can — a refused CDC declare is NOT such a source, since `land_cdc` hardcodes framing on
  for the changelog it creates). Without it, the disagreement was invisible:
  `coerce_batch_to_ice` iterates the ICEBERG field list, so too few fields silently
  **dropped** the stamped framing columns while the offset run still committed (#624's
  failure mode with no race at all), and too many fields **panicked** indexing
  `batch.column(i)` past the batch's column count. Both are now a `Validation` error.
  Three limits are known and deliberate, not omissions:
  - it compares names and order only, **not** types or nullability — a `long`→`string`
    divergence still slips past this guard and fails later in `RecordBatch::try_new` as a
    `Backend` error, not a `Validation` one;
  - `land_additive` is not guarded by it at all: `write_object_data_files` builds the
    Parquet schema it writes from `ice_schema(columns)` — the write's own column view —
    rather than from the table's loaded physical schema, so it has nothing to disagree
    with and cannot drop a column or index past the batch;
  - correspondingly, a table an additive land has evolved is left with its physical
    Iceberg schema permanently behind the mirror's tracked columns (`land_additive`'s own
    doc comment: "the real Iceberg metadata schema is intentionally not evolved", the
    accepted `iss-iceberg-inline-visibility` gap) — and **any** subsequent Parquet write
    resubmitting that wider column view is now refused by `assert_physical_schema_agrees`
    before a byte is written, not just a later plain land: the CDC flush
    (`iceberg_flush.rs:185`), the COW overwrite (`engine-serving/src/action_writer.rs:165`)
    and the consolidate fold (`engine-serving/src/consolidate.rs:658`) all load-then-coerce
    through `append_parquet_snapshot` too. This is a **status change, not merely an earlier
    one**: the old path wrote the orphan Parquet first and only then failed at commit, where
    `reconcile_and_project`'s `schema evolution unsupported: column "c" was dropped` was
    flattened to a bare string (`iceberg_sql_catalog/commit_mirror.rs:465`), re-boxed as
    `ControlPlaneError::Backend` (`iceberg_landing.rs:352`) and surfaced by ingest's
    `other => ApiError::internal` fallthrough as an **opaque 500**. The new refusal is a
    `Validation` carrying both field lists — a **400** that names the divergence. A caller
    matching the old "stable, matchable" marker (`iceberg_schema_evolution.rs:18`) will not
    see it on this path any more; it now reads `physical schema disagrees:`.
- **A direct batch land at a CDC table's changelog target is now refused (#624) — a
  behaviour change.** `land_parquet`'s batch branch now calls `pg_refuse_stream_target`
  (`iceberg_landing.rs:1062`), joining the other **Parquet** write paths that already take
  this guard (`write_steps`, `IcebergTx::commit`, `overwrite_with_cap`); it was the last
  *Parquet* path without it. A plain batch land addressed directly at `<base>__changelog` —
  which `land_cdc` creates WITH framing — previously took the batch branch and **wrote
  into framed storage**; it is now refused with `stream-table target refused:`. The guard
  is a pre-flight read on a pooled connection, the same shape `overwrite_with_cap` already
  uses and documents, not an in-transaction check — so the residual race window (a
  concurrent CDC declare committing the changelog between the refusal's read and the
  write) is backstopped by `assert_physical_schema_agrees` above, which re-reads the real
  Iceberg schema immediately before the write: a lost race still yields a `Validation`
  error rather than silent corruption.
- **The inline door is now closed too (#703).** At the time the Parquet refusal above
  landed, the **inline** tier carried no equivalent guard, and `land_cdc` routes any write
  at or under `inline_byte_limit` there rather than through Parquet — so a sufficiently
  *small* direct POST at `<base>__changelog` still reached unguarded inline storage,
  registering an unframed mirror schema that wedged the base table's flush. Both
  transactional inline writers now call the changelog-specific sibling guard
  `pg_refuse_changelog_target` (`postgres/src/stream.rs`) before any projection:
  `inline_append_decl` — and therefore its thin wrappers `inline_append` and
  `inline_append_mv` — and `write_inline_delta`. Unlike the Parquet guard above, this check
  runs **inside the write's own transaction**, not as a pre-flight read on a pooled
  connection. What actually closes the race against a concurrent CDC declare is not this
  guard alone but its combination with the adoption guard below
  (`pg_refuse_changelog_adoption`) and the `iceberg_mirror.table` unique-index serialization
  `ensure_table_witnessed` already provides: if the inline write commits first, the
  declare's `ensure_table_witnessed` observes `created = false` and
  `pg_refuse_changelog_adoption` sees the inline write's now-live columns and refuses the
  declare; if the declare commits first, the inline write's guard blocks on the row insert
  and then observes the committed `changelog_table_id`. Against a **genesis** changelog —
  the only case either guard is built to see — there is no interleaving that slips an
  unframed inline row past both. It is not airtight against every reachable mirror state,
  though: if the changelog's mirror row already exists committed with **zero live columns**
  (reachable via `overwrite_truncate`'s bare `ensure_table` call in `iceberg_landing.rs`,
  against a not-yet-existing `s.foo__changelog` — it creates the row and projects no
  columns), a declare's `live_columns` read can land before a concurrent inline write
  commits while that inline write's own guard read landed before the declare committed:
  both checks pass, both writes commit, and the changelog ends up unframed anyway. This
  contrived interleaving is a real, if narrow, gap — not a case this guard closes. On the
  action-write path, `IcebergActionWriter::write_object` maps the refusal's `Validation` to
  a 4xx (`EngineServingError::Validation`), matching how its siblings `write_steps` and
  `overwrite_table` already surface the Parquet guard's refusal.
- **A CDC declare can no longer silently adopt a pre-existing `<base>__changelog` (#703).**
  `land_cdc` creates the changelog's Iceberg metadata create-if-absent, and
  `pg_first_declare`'s mirror-side resolve was likewise plain create-if-absent — so
  declaring a base table CDC for the first time would adopt whatever already sat under its
  computed changelog name, data and all, with no warning. `pg_first_declare` now resolves
  the changelog via `ensure_table_witnessed` and, when the row was NOT freshly created,
  calls `pg_refuse_changelog_adoption`: a `Validation` naming the changelog when it already
  carries live mirror columns, committed Iceberg `data_file` rows, or live inline rows. A
  genesis changelog (the only case a normal first declare reaches) has none of the three
  and passes untouched. **Consequence, not a bug:** dropping a CDC base and redeclaring it
  CDC again will find its OWN old changelog still present — a catalog drop of the base does
  not cascade to the changelog — and the redeclare is refused by this same guard. Cascading
  the drop is a follow-up (#726), not something this guard does.
- **A changelog whose mirror is already unframed makes the CDC write refuse by name
  (#703), with manual, not automatic, repair.** The inline and declare guards above close
  every *production* write path that could leave a CDC changelog's mirror schema unframed
  going forward, but a deployment that was poisoned by the inline door **before** those
  guards existed still carries a changelog whose live mirror columns are the bare user
  list, missing `loom_change_kind`/`loom_bucket`/`loom_offset`. Left uncaught, the next flush's
  schema-evolution reconcile would fail opaquely — `schema evolution unsupported: new
  column "loom_change_kind" is not nullable`, naming neither the changelog nor the cause.
  `refuse_unframed_changelog` (`iceberg_flush.rs`) pre-flights this: it compares the
  changelog's live mirror column names against the base-plus-framing list the write is
  about to project. An empty mirror (never written) or an already-matching one is
  untouched; a name mismatch returns `Validation` naming the changelog and quoting both
  column lists. **Both changelog writers take it**, each before it reserves anything:
  `flush_locked_cdc`, and — since #731 — the bulk direct-to-Parquet land, which runs it in
  `resolve_changelog_target` *before* the attempt loop and so before any offset run is
  reserved. The message therefore carries the calling path as a prefix (`cdc flush:` or
  `bulk cdc land:`) instead of the hard-coded `cdc flush:` of its single-caller days — a
  prefix that would have been a lie on the land path. This is
  **diagnosis, not prevention** — it cannot repair the wedge itself, because the right fix
  depends on data the flush can't infer (whether the existing unframed rows are worth
  keeping). Because the refusal is a deterministic `ControlPlaneError::Validation`, the
  worker **abandons** the flush job rather than retrying it forever (#704, landed) — so the
  error surfaces once in the abandon log and the table then sits un-flushed until an operator
  acts, with its inline tier growing in the meantime. See *Recovering an abandoned flush*
  below for how to re-arm the trigger afterwards. An operator facing this error should:
  confirm which
  deployment window produced the unframed rows (anything committed before this door
  closed); decide whether those rows are disposable or must be preserved; and if
  disposable, drop the changelog's Iceberg table and its mirror/inline rows outright (not
  through a CDC redeclare — the base's own `stream.stream_table` row already exists, so a
  redeclare takes `reconcile_stream_mode`'s steady-state `(Some, Some)` arm and never
  reaches `pg_first_declare` at all; the adoption guard above is simply never invoked on
  this path, so a redeclare cannot recreate or repair the changelog) so the next flush
  recreates it fresh and framed. If the rows must be preserved, the
  repair is a one-off backfill outside any shipped code path: add the three framing columns
  to the changelog's registered mirror schema and backfill `loom_change_kind`/
  `loom_bucket`/`loom_offset` onto every already-committed Parquet file and inline row by
  hand before the next flush runs. There is no tool for this; it is exactly the kind of
  by-hand intervention the legacy-shadowed-log-table repair below also requires.
- **The same "no retroactive conversion" policy is now also enforced
  structurally at the primitive (#625).** `pg_declare_stream`/`pg_declare_cdc`
  (`postgres/src/stream.rs`) each call a shared guard,
  `pg_refuse_declare_over_data`, before creating the registry row — refusing
  any declaration when the table already holds Iceberg `data_file` rows or
  live inline rows, as a `Validation` error, independent of and in addition to
  the `pre_existing` mirror-row witness above. This closes a back door where
  the raw `StreamTables` trait (`declare_stream`/`declare_cdc`) could be
  called directly, bypassing `reconcile_stream_mode`'s witness check
  entirely. Its effect on GC: the MV floor's fail-safe hold-forever case for a
  file or inline row with no `loom_offset`/`loom_bucket` framing
  (`iceberg_gc::victim_data_files` / `delete_end_capped_inline_rows`, see
  *Retention* below) is now UNREACHABLE for routine pre-declaration data — the
  guard refuses the declaration before such a row could ever exist under a
  stream registry — leaving that hold in place only as defense-in-depth for
  genuinely corrupt or absent stats.
- A request against a table already declared a **different kind** is rejected as
  `Validation`, in **either** direction (#432): `mode=cdc` against an existing
  `log` table, and `mode=stream` (log) against an existing `cdc` table — the
  latter even when the bucket counts match, which is the only case where the
  count check alone would have let it through. Because both HTTP surfaces and
  the micro-batch MV commit path share this seam, the same guard also refuses an
  MV whose declared **log** output names a pre-existing CDC table (a commit that
  would otherwise stamp log-framing into CDC storage). A *different* bucket count
  still reports the count `Conflict` first, in both directions.
- A concurrent first-writer race is resolved by an `ON CONFLICT DO NOTHING`
  insert followed by a re-read; the loser's request is validated against
  whatever the winner actually recorded — and that re-read (`pg_stream_meta`,
  no new SQL) now checks **everything** the count-equal redeclare arm already
  checked, not just the bucket count: a disagreeing `kind` is a `Validation`
  worded distinctly ("declared concurrently with a different stream kind") so
  it stays distinguishable from the redeclare arm's own kind rejection, and a
  disagreeing `merge_engine` or `bucket_key` (for a `Cdc` request) is a
  `Conflict`/`Validation` respectively, mirroring the redeclare arm's guards.
  The redeclare arm itself gained the matching `bucket_key` guard it was
  missing (it already checked `kind` and `merge_engine`), so both arms are now
  symmetric. All of this validation runs, and can reject, **before** the CDC
  sub-branch's changelog writes (`ensure_table`/`pg_set_changelog_table_id`) —
  a rejected declare performs no writes at all, where previously a losing CDC
  declare could stamp `changelog_table_id` onto the winner's log row before
  being rejected. Because `ensure_table_witnessed` serializes the mirror-row
  create via a partial unique index, no two production transactions can
  actually contend on this path any more — it is defense-in-depth, reached
  only by tests driving the seam directly with a synthetic `tid`.

Declaration runs **inside the write's own transaction**, so it commits iff the
write does. For a fresh CDC declaration it also creates and registers the
changelog table in the same transaction (see *Dual Iceberg tables* below).

## Framing columns and bucket assignment

Every inline table carries three universal framing columns
(`iceberg_inline.rs`, following the `loom_tombstone` precedent): a
not-null `loom_change_kind` (`+I` / `-U` / `+U` / `-D`, default `+I`), and
nullable `loom_bucket`/`loom_offset`, populated only for declared stream
tables. These are inline-physical bookkeeping columns — never part of a
table's `ColumnSpec` — so a single **`is_reserved` filter** (the `loom_`
prefix) already excludes them from every logical-schema derivation site
(`PgTableProvider`, `IcebergMirrorTableProvider`, `GET /datasets` schema
reporting): ordinary reads never see them.

Bucket assignment differs by flavor, computed once per batch by the shared
`assign_row_framing` / `assign_row_framing_with_meta` primitive, whose per-row
bucket math is the single `bucket_for_row` both tiers reach — the inline tier
(`inline_append`) and the bulk direct-write Parquet tier
(`iceberg_landing::land`/`land_cdc`) assign identical buckets from the same
code path, so the two tiers cannot drift apart again:

- **Log tables:** `bucket = row_index % bucket_count` — a within-batch
  round-robin with no cross-batch balancing cursor (a documented v1
  simplification, `#fut-stream-partitioning`).
- **CDC tables:** `bucket = stable_hash(identity_cell) % bucket_count`
  (the hash is only stable within a toolchain pin — see #717), reusing the
  same deterministic hash family as the inline CAS's `advisory_key_for_id`.
  Every event for one identity — its `+I`, each
  `(−U,+U)` pair, its eventual `−D` — lands in the **same bucket**, so a
  key's whole change history stays ordered together and LastRow compaction
  can fold per identity correctly. The invariant holds on **both** landing
  tiers: `stream_cdc_bucket` proves it on the inline tier, and
  `stream_cdc_bucket_parquet` proves it on the bulk Parquet tier — including
  parity between the two (one identity's events hash to the same bucket
  whichever tier lands them).

For each touched bucket, `pg_allocate_offset(&mut *tx, tid, bucket, count)`
(`stream.rs:436`) reserves a contiguous offset run **inside the write's own
transaction** — offsets are assigned iff the write commits; a rollback frees
the run. Ordering is guaranteed **per bucket only**, not globally.

**Both landing tiers now reach the changelog, each by its own route (#731).** The
two tiers agree on buckets and offsets (above), but they used to disagree on
whether the event was ever *readable* as a change event, because the subscribe
feed reads exactly two tiers (`changelog_feed_scan_at`, see **Subscribe / tail
feed**): the changelog's Iceberg files ∪ the base table's live Postgres inline
tail.

- **Inline tier** — the land writes inline rows, which the feed reads directly as
  its second tier, and `flush_locked_cdc` later moves them into the changelog's
  files on one transaction (see **Dual Iceberg tables**). The event is inline
  **XOR** in files at every instant.
- **Bulk direct-to-Parquet tier** (a batch over `inline_byte_limit`) — the land
  never enters inline storage, so it now **dual-writes** instead:
  `land_parquet_stream` stages the *identical* stamped batch to
  `<base>__changelog` on the **same transaction** as the base append
  (`stage_stream_appends`, `postgres/src/iceberg_landing.rs`), so the changelog
  file and the base file become live together or not at all. The changelog leg is
  attempted only once the base leg has staged cleanly on that transaction, and a
  lost CAS retries both legs together after reloading both handles
  (`reload_handles`). Before this, a bulk-landed CDC row was base-table Parquet —
  neither feed tier — so no poll would ever find it.

A bulk land is `+I`-only (`stamp_framing` hardcodes the kind), so unlike the
flush — which splits its captured rows via `filter_out_minus_u` — the two legs
here write the **same** rows at the **same** `(loom_bucket, loom_offset)`: exactly
what an inline land followed by a flush would have written. **Whether the
changelog leg runs at all is decided by the committed registry, not by the call.**
CDC-ness is read from `StreamMeta.kind` (via `resolve_changelog_target`), never
from the call's own `StreamDecl`, because `reconcile_stream_mode`'s
`(None, existing)` arm answers a re-land of an already-declared CDC table from the
registry — such a call carries no CDC marker of its own, and keying off it would
silently skip the changelog. Entry to `land_parquet_stream` proves a committed
declaration (`claim_stream_mode` commits it first), so a *missing* registry row
there is raised as an invariant violation rather than answered as "not CDC". A
declared **log** table reaches the same code and owns no changelog sibling, so its
changelog leg is simply absent — but it still gets the notify. Pinned by
`//src/control-plane/postgres:stream-cdc-dual-land` (the storage layer: base and
changelog hold the same rows) and
`//src/services/query-api:stream-subscribe-cdc-suite` (the feed actually emits a
bulk-landed CDC row).

## CDC event emission on the mutation path

The identity-targeted inline-shadow mutation path (`run_mutate`/`run_insert`
in query-api's action router, landed by `road-cow-inline-shadow`) already
captured the identity, the CAS version token, and — for updates — the prior
row image. On a table whose `stream_kind` is `cdc`, `write_delta` emits the
full Flink-style change sequence instead of a single row:

- **Insert → `+I`.** The inserted row, stamped with bucket + offset exactly
  as a log-table append.
- **Update → an adjacent `(−U, +U)` pair.** `write_delta` gained a CDC
  variant that writes **two** inline rows: a **`−U` before-image** (the
  prior row `run_mutate` already holds) and the existing **`+U` after-image**.
  Both carry the mutation's own `begin_snapshot`/version token (so the `−U`
  does not perturb CAS) and receive **consecutive offsets in the identity's
  bucket**, `−U` first — a retract-capable consumer sees a well-formed
  retract/append pair.
- **Delete → `−D` with the full prior image.** Non-CDC identity tables keep
  today's NULL-column tombstone (byte-identical); a CDC table's `−D` carries
  the complete prior row so the changelog event is self-contained, with
  `loom_tombstone=true` still set so it hides the base row in merge-on-read.

The before-image itself is threaded end-to-end as a new, optional
`WriteDeltaRequest.before_ipc`/`before_columns_json` pair on the
`EngineControl` wire (`engine_control.proto`) and the `ActionEngine` trait —
present only for CDC updates/deletes, empty (absent) otherwise, so non-CDC
call sites are unaffected.

**The `−U` row is a changelog-only event, never current state.** Three
separate read predicates independently exclude it — `read_max_version` and
`inline_live_batch` (`and (loom_change_kind is null or loom_change_kind <>
'-U')`), and, discovered later by an end-to-end CDC lifecycle test, the
`GET /objects` serving merge view's base predicate (a `(-U, +U)` pair shares
one `begin_snapshot`, so a snapshot-only tie-break resolved to scan order and
briefly served the stale `-U` image — fixed by extending the same exclusion
to that third site). A dedicated `inline_live_batch_full` read exists
alongside the filtered ones, used only by the changelog flush path and by
consolidation's fold (which needs every event, including `−U`, but never lets
one win).

**A CDC table's first typed UPDATE/DELETE could fail to provision inline
storage at all (#443).** `write_inline_delta` (`iceberg_inline.rs`) provisions
`inline_<tid>` from `full_live_column_specs` — the table's live
`iceberg_mirror.column` set, which for a declared stream table already
includes the three framing columns above. `inline_ddl` separately hardcodes
those same reserved columns and appends the caller's list, so a CREATE TABLE
built from the unfiltered set named `loom_change_kind` twice and died with
`column "loom_change_kind" specified more than once`. This was reachable for a
CDC table whose land went straight to Parquet (`land_parquet_stream` registers
framing on the mirror but never provisions inline storage), so the table's
first typed UPDATE/DELETE — a supported CDC operation — was what CREATEs
`inline_<tid>`. The failure was self-masking: that error is SQLSTATE 42701,
which `is_duplicate_object_race` treats as a benign concurrent-create and
swallows, so the caller instead saw a misleading `relation
"iceberg_mirror.inline_<tid>" does not exist` from the next ALTER. Fixed by
excluding reserved columns (`iceberg_catalog::is_reserved`) from
`full_live_column_specs`, restoring the invariant `inline_append_decl` already
held: `ensure_inline_schema` is handed the data columns only, and `inline_ddl`
owns the reserved ones — de-duplicating inside `inline_ddl` instead was
rejected, since it would silently accept and drop a caller-supplied
`loom_bucket` of the wrong type. (The log-table variant of this shape is
already refused outright by `pg_stream_meta_for_typed_write` — see *typed
UPDATE/DELETE against a declared log table is refused*, under **Continuous /
standing queries (materialized views)** below; CDC is not, and must not be.
`is_duplicate_object_race`'s 42701 entry is still correct for the ALTER
path — tightening it for the CREATE case is a behavioral change to
concurrent-DDL handling, left out of scope.) The
`//src/control-plane/postgres:cdc-parquet-typed-delta` fixture test asserts
the premise (a Parquet-landed CDC table has framing live in the mirror but no
inline table) and then drives a real typed DELETE and UPDATE through
`write_inline_delta` to their framed `−D` and `−U`/`+U` rows.

## Dual Iceberg tables

A declared CDC table is **two** Iceberg tables, one registry row
(`changelog_table_id` pointing at the second):

- **Current-state base** — the same table `ensure_iceberg_table` always
  created; unchanged merge-on-read; carries only `+I`/`+U`/`−D` deltas.
- **Changelog** — `<schema>.<name>__changelog`, created **at declaration**
  (not lazily) with `include_framing=true`, so its physical schema is *user
  columns + `loom_change_kind`/`loom_bucket`/`loom_offset`*. Append-only;
  holds **every** event including `−U`. `is_reserved` keeps its framing out
  of any logical schema, same as slice 1. The user-facing changelog read is
  the subscribe/tail feed (see **Subscribe / tail feed** below).

**Flush dual-writes both tables in one Postgres transaction.**
`flush_locked` (`iceberg_flush.rs`), on a `kind='cdc'` table, partitions the
captured live inline rows by `loom_change_kind`, appends the current-state
subset to the base and the full event set to the changelog via
`append_batches_on_tx` on one caller-owned transaction, and retries the whole
attempt on a lost CAS — so both mirror snapshots advance together or not at
all. Inline rows are end-capped exactly once, on the base append. Non-CDC
flush is byte-identical to before (no partition step, no second table). The
prior has_shadow suppression that kept a shadowed cow-inline-shadow table out
of the byte-triggered flush enqueue is **lifted for CDC** — its dual-write
flush is delta-aware and safe — while non-CDC identity tables keep it.

**Flush is not the only writer of the changelog (#731).** A bulk
direct-to-Parquet land — a batch over `inline_byte_limit`, which never enters
inline storage and so can never be flushed — appends the same stamped rows to the
changelog on its own landing transaction instead; see *Framing columns and bucket
assignment* → **Both landing tiers now reach the changelog**. The two writers do
not overlap: flush moves rows that went *through* inline storage, the bulk land
writes rows that never did.

**Overwrite preserves framing for a declared stream table.**
`overwrite_parquet_snapshot`'s `include_framing` flag — previously hardcoded
`false` — is now derived from the stream registry (`pg_stream_bucket_count`
on the resolved table id): `true` for any declared log/CDC table (so a COW
overwrite doesn't silently drop `loom_*` from the physical schema mid-life),
`false` (byte-identical) for a plain batch table.

### Recovering an abandoned flush

An abandoned `flush_table` job (a deterministic refusal — e.g. the physical
Iceberg schema disagreeing with the mirror's — is never retried, #704; see
**Control-RPC error taxonomy** below) does not clear
`iceberg_mirror.inline_trigger.enqueued` — only a flush that actually runs
does, via `reset_inline_trigger` (the one other caller is
`stream_consolidate`'s COW-fold self-heal, `consolidate_cow_locked` in
`engine-serving/src/consolidate.rs`, which also clears a stale trigger on a
shadow-bearing non-CDC identity table — so on such a table a consolidate run
landing after an abandoned flush can disarm the trigger and re-open
byte-triggering into the same refusal) — and `inline_append`'s byte-trigger
enqueue only fires when that flag is already clear (`iceberg_inline.rs:913-915`),
so the table stops auto-flushing until an operator intervenes. That is by
design: the refusal means the physical Iceberg table and the mirror's column
view have diverged, and silently re-enqueuing the same flush would either
re-fail forever or write into a table whose schema the mirror can no longer
account for. Recovery: find the `"job abandoned"` `error!` line (it carries
the job `kind`, and for a flush the refusal message names the divergent
`schema.table`), reconcile the physical Iceberg schema with the mirror's
column view, then enqueue one `flush_table` job for that table by hand. A
flush that now succeeds calls `reset_inline_trigger`, and normal
byte-triggering resumes.

## Compaction: `consolidate_stream`

A **new, distinct worker job kind** (`stream_consolidate`, separate from
`flush_table` and the Parquet-coalescing `compact_table`, which only merges
small files and never folds deltas) drives engine-side LastRow compaction
(`src/services/engine-serving/src/consolidate.rs`). The RPC/job-kind name
(`ConsolidateStream`/`stream_consolidate`) is unchanged, but the entry point
is now `consolidate_table`, which dispatches per table kind: a declared CDC
table takes the fold below; a non-CDC identity table with a live shadow
(`has_shadow`) takes the sibling `Precedence::Snapshot` (COW) fold documented
in `docs/system-capabilities/engine.md`'s consolidation section; any other
table is a no-op. The two folds share the trigger, the dispatch entry point,
and the wire names — only the fold and its precedence differ.

The CDC fold itself:

- Reads the CDC base's physical framed rows — live Parquet files **union**
  any still-live inline tail (so a consolidate that races ahead of a flush
  still folds correctly; `inline_live_batch_full` keeps `−U` rows in the read
  but they never win the fold, since their adjacent `+U` always carries a
  greater `loom_offset`).
- Reads **only the tiers that exist** (#440). The file leg is taken only when
  the base actually has live Parquet files, and the fold's `union all` is
  assembled from the registered tiers — because `read_files_as_batches` calls
  `catalog.load_table` *before* it looks at its path list, and a CDC base has
  no `iceberg_tables` row until its first Parquet write (a CDC declare
  pre-creates only the *changelog* table). Since the enqueue trigger is the
  inline delta-row count, which needs no flush, a base that has only ever been
  inline-appended reaches the fold with an empty file list: it now consolidates
  on the inline tier alone, and the fold's own overwrite creates the base's
  Iceberg table (`append_parquet_snapshot` → `ensure_iceberg_table`). A base
  whose every identity folds to a `−D` yields zero rows and short-circuits to
  the mirror-only `overwrite_truncate`, which is likewise safe with no
  `iceberg_tables` row.
- A base with **neither** tier is a no-op that still clears `has_shadow` **and
  the consolidate trigger** (#440). The trigger is armed by the enqueue and
  cleared only by a completed consolidate, and the enqueue condition is
  `delta_count >= effective && !enqueued` — so a consolidate that errored or
  returned early without clearing latched `enqueued = true` permanently, and
  that table could never enqueue another `stream_consolidate` even after a
  later flush would have made it succeed.
- Folds by **`loom_offset` descending per identity** (`row_number() over
  (partition by <identity> order by loom_offset desc)`, `_rn = 1`), dropping
  a `−D`-tombstoned winner so a deleted identity does not resurrect.
- Rewrites the base via `overwrite_parquet_snapshot_consuming`
  (framing-preserving, the same targeted primitive the COW consolidation fold
  uses): the commit carries an `InlineEndCap` naming exactly the row ids the
  fold read and folded, so a mutation committing mid-consolidation is left
  live rather than end-capped unfolded — the drive-by fix for
  `iss-consolidate-stream-lost-write` (the CDC arm previously blanket-capped
  every live inline row via plain `overwrite_parquet_snapshot`, which could
  silently drop such a race). Also clears `has_shadow` and disarms the
  consolidate trigger (below).
- **Never touches the changelog** — it is the durable, always-resumable log;
  its retention rides the age-based `gc_table` pass, not compaction.
- A non-CDC table, or a CDC table with no snapshot yet, is a documented
  no-op returning snapshot id `0`.

**Enqueue** mirrors the byte-trigger flush pattern: `write_inline_delta`
accrues CDC delta-row counts in a sibling `iceberg_mirror.consolidate_trigger`
table and enqueues one `stream_consolidate` job, armed-once, on crossing
`EngineTuning::consolidate_delta_threshold` (env
`LOOM_CONSOLIDATE_DELTA_THRESHOLD`, default 128). The worker side
(`stream_consolidate_job.rs`) is a thin trigger — a
`handle_stream_consolidate` handler reusing `run_wire_job`'s parse-then-RPC
shape, dispatching straight to `EngineControl::ConsolidateStream`. Two
production-wiring gaps were caught and fixed in follow-up commits: the
threshold was initially wired only through test constructors
(`IcebergActionWriter::write_delta` hardcoded `None`) — fixed by threading
`with_consolidate_delta_threshold`/`EngineTuning::consolidate_delta_threshold`
into `engine::run`; and `consolidate_stream` initially read-then-overwrote the
base with **no lock**, so a flush committing in that window could be
end-capped by the overwrite without its rows ever entering the fold (silent
data loss) — fixed by taking the same per-table advisory lock
(`iceberg_flush::lock_table`) flush/GC already share across the whole
read+fold+overwrite window; `pg_advisory_xact_lock` blocks rather than
skip/retries, exactly mirroring `flush_table`'s own contention behavior
against a concurrent flush/GC.

## Merge engines

A declared CDC table folds its current-state base per-identity by a per-table,
**immutable** `merge_engine` (`stream.stream_table.merge_engine`, migration
`0040`; default `last_row`). Both fold sites — compaction
(`consolidate_stream`) and merge-on-read (`build_merge_view`) — render the same
engine to their `ROW_NUMBER() ... ORDER BY` window, so the choice is honored
identically on read and after a consolidate. A `-D` winner drops the identity
under **all** engines; the durable changelog is engine-agnostic (it keeps every
event regardless).

| Engine | Winner = rank 1 (`PARTITION BY identity ORDER BY …`) | Needs a version col |
| --- | --- | --- |
| `last_row` (default) | `loom_offset DESC` — byte-identical to the pre-engine fold | no |
| `first_row` | `loom_offset ASC` — "first write wins"; later `+U`/`-D` events for a key are ignored for current-state (they still land in the changelog) | no |
| `versioned` | `"<version_col>" DESC, loom_offset DESC` — highest domain version wins; offset tie-breaks (last-write-within-version). Handles out-of-order arrival | yes |

The engine is chosen at CDC bind time: `?merge_engine=<engine>` on
`POST /models/{type}` (alongside `?mode=cdc&buckets=N`), defaulting to
`last_row`. **Declaration-time validation** (`reconcile_stream_mode`, the seam
every declarer — HTTP or direct `land_cdc` — passes through) rejects
`merge_engine=versioned` unless the bound type declares a `version` property
(`ObjectType.version`, an ordinary user column, migration `0039`) of an
orderable logical type (`Integer` / `Long` / `Timestamp`); a redeclare with a
different engine is a `Conflict`. The version column is resolved live at the
fold sites via `version_for_table` (mirroring `identity_for_table`), never
copied onto the registry.

**`Versioned` stays correct across consolidate cycles.** A consolidate
physically rewrites the base to the highest-version winner; a *later* event
carrying a *lower* version still loses on the next read, because the folded
winner's version is preserved in the base. (The `last_row` default renders the
exact `loom_offset DESC` expressions in use before this work, so non-CDC and
non-versioned paths are byte-identical.)

The *aggregate-class* engines — Aggregation (per-column sum/max/min/count) and
PartialUpdate (last-non-null field merge), which *combine* rows rather than pick
one and need per-column merge-policy on the ontology model — are deferred
(`#fut-stream-merge-aggregate`).

## Reads stay correct across the whole lifecycle

Current-state reads (`GET /objects`, link traversal, `GET /datasets`) are
**merge-on-read**, generalized in `build_serving_provider`/`build_merge_view`
(`src/services/engine-serving/src/serving.rs`) around a `Precedence` enum:

- `Precedence::Snapshot` — the original non-CDC behavior, deduping by
  `begin_snapshot`/`loom_tombstone`, byte-identical to before this work.
- `Precedence::Offset` — CDC identity tables, deduping by `loom_offset`
  descending per identity, dropping a `loom_change_kind = '-D'` winner.

This matters because a CDC base can legitimately hold **multiple physical
rows per identity plus `−D` tombstones** in the file tier itself (dual-write
flush lands the whole `+I/+U/−D` delta history, not just the latest row per
identity — that's compaction's job, and it runs asynchronously on a
threshold, not synchronously with flush). An identity-table branch of
`build_serving_provider` originally returned the **raw, undeduped** file
provider for this shape, so `GET /objects` in the window after a flush but
before the next consolidation duplicated rows per identity and could
resurrect a `−D`-deleted id. A regression test (`stream_cdc_read_mid_window`)
pins the fix: reads in that window are deduped and tombstone-correct
regardless of whether consolidation has run yet. `ontology::stream_meta_for_table`
is the predicate that routes a CDC table into the engine-aware `Offset`
precedence (fetching kind + `merge_engine` in one lookup); framing columns are
exposed to the fold internally but
never leak into the projected output.

## Subscribe / tail feed

A CDC table's durable changelog is readable as a **governed, offset-resumable,
ordered change-event feed**: `GET /objects/{type}/changes` streams
newline-delimited JSON (NDJSON), one change event per line
(`{bucket, offset, change_kind, fields, cursor}`), ordered by
`(loom_bucket, loom_offset)` and driven to sub-second freshness by a
`pg_notify` wakeup fired inside the CDC inline-write commit transaction.

- **The feed is a plain disjoint `UNION ALL`** of the changelog Iceberg files
  ∪ the base table's live inline tail. Because flush appends to the changelog
  **and** end-caps the same inline rows on one transaction (`flush_locked_cdc`),
  an event is inline **XOR** in files at any instant — so the union needs **no
  dedup and no flush watermark** for correctness. The bulk landing tier's own
  changelog dual-write (#731) preserves that disjointness by a different route
  rather than threatening it: those rows never enter inline storage at all, so
  they are only ever in files. The one invented primitive,
  `changelog_feed_scan` (`src/services/engine-serving/src/feed.rs`), is that
  ordered, `LIMIT`-bounded union; `−U` before-images are included (the changelog
  contract is full events).
- **The cursor is client-held, opaque, and unsigned.** `?cursor=` is a
  `base64url` blob of the per-bucket resume map plus the type it was minted for
  (rejected on a type mismatch); `earliest` boots from offset 0, `latest` joins
  the tail (per-bucket `peek_offset`). Each emitted line carries a `cursor`
  positioned **after** that event, so a consumer reconnects from its last-seen
  line. The server holds **no per-consumer state** — N consumers are N
  independent streams over the shared changelog; a tampered cursor only corrupts
  the consumer's own position (it carries no authority). `?max_events=N` bounds a
  catch-up read; unset is an endless tail.
- **Governance is enforced at connect and per batch.** Every connect re-runs
  `resolve_governed` (coarse Read deny-before-existence → row/column policy) —
  identical to `GET /objects/{type}` — and each scanned page is wrapped in
  `GovernedTableProvider` before the ordered read, so a subject never sees an
  event, or a column, it may not read, on any batch (`−U/+U/+D/−D` of an
  ACL-filtered identity are all filtered; a masked column reads as the mask
  marker on every event). Policy is resolved at connect; a mid-stream policy
  change takes effect on the next reconnect. `?fields=` intersects the governed
  columns; `loom_*` framing surfaces only as the envelope `bucket`/`offset`/
  `change_kind`, never as a `fields` key.
- **Freshness** rides a `pg_notify('loom_changelog:{base_tid}')` fired inside the
  commit of **either** landing tier (buffered until commit, like the queue's enqueue
  notify), with a poll-fallback timer bounding a missed notify (`await_changelog`,
  mirroring `await_jobs`). Both tiers fire it, for log and CDC alike: the inline
  write (`inline_append`/`write_inline_delta`) always did, and since #731 the bulk
  direct-to-Parquet land does too — `stage_stream_appends`
  (`postgres/src/iceberg_landing.rs`) calls `pg_notify_changelog` on the
  transaction it staged the appends on, only once they staged cleanly, so a
  rolled-back land stays silent.
- **Transport-agnostic contract.** The `ChangeEvent` record and cursor live in
  `control-plane/core`; NDJSON is the HTTP framing. The feed is served on the
  production wire, not just in-process: three unary `EngineControl` RPCs —
  `ChangelogLatest` (the subscribability probe), `ChangelogFeed` (one bounded
  governed page), and `AwaitChangelog` (the long-poll wake) — implement the
  three `ServingEngine` feed methods on `EngineServingClient`
  (`src/services/query-api/src/engine_client.rs`), so `GET
  /objects/{type}/changes` no longer answers `501` in production. A page
  crosses the wire as `page_json` (a serialized `ChangeFeedPage`), the same
  `*_json` convention the governance-read RPCs already use; the engine clamps
  `limit` server-side (`MAX_FEED_LIMIT = 1024`,
  `src/services/engine/src/service.rs`). Governance is enforced **engine-side**
  from a caller-resolved `WirePolicy` (row filters + denied + masked,
  `engine-wire/src/client.rs`) — the subject identity never crosses the wire,
  only the already-resolved policy does.
- **The consistency contract.** One feed page is read at ONE pinned pair of
  snapshots: `current_snapshots_pair` (`postgres/src/iceberg_catalog.rs`) reads
  the changelog snapshot and the base snapshot in a single SQL statement, so
  both come from one Postgres MVCC snapshot. The inline tier is as-of by
  construction (`mvcc_live_pred`, `postgres/src/iceberg_inline.rs`); the file
  tier is pinned explicitly to the same pair before either tier is read
  (`engine-serving/src/feed.rs`). **Do not refactor this back into two
  independent `current_snapshot` calls** — that reintroduces the torn read a
  flush landing between the two reads used to open (previously
  `iss-stream-feed-torn-read`): the file tier goes stale mid-page while inline
  advances past it, leaving a hole neither tier covers, and the per-event
  `next` fold silently skips it forever for that consumer.
- **Log (append-only) tables subscribe too, via a kind-agnostic dispatch (#429).**
  An append-only log table carries the same offset framing but has no changelog
  sibling — the base rows *are* the log — so `changelog_feed_scan` keys off
  `StreamMeta.kind` (resolved by `stream_meta_for`, `postgres/src/stream.rs`) and
  routes a `Log` table to `log_feed_scan_at`, which reads the base table's **own**
  files ∪ inline tail (`build_base_file_tier` mirroring the changelog
  `build_file_tier`, `mv_delta_scan`'s union shape) with `change_kind` the stored
  constant `'+I'`. A `Log` table pins a **single** base snapshot (no changelog
  sibling to tear), while CDC keeps the pinned-pair path unchanged; both arms
  share one `union_govern_read` tail (union → `GovernedTableProvider` → ordered
  resume read → decode), so governance, framing exemption, cursor, and NDJSON
  contract are identical. The positions probe (`changelog_positions_latest`) and
  the inline-append `pg_notify` wakeup were relaxed from `Cdc`-only to `Cdc | Log`;
  because the kind dispatch lives engine-side in the `ChangelogFeed` RPC, log
  tables serve over the production wire with **no wire/client/handler change**.

## Continuous / standing queries (materialized views)

Shipped as `road-stream-continuous` (#418).

**Materialized views are a fourth `TransformBody` kind, not a new subsystem.**
`TransformBody::MicroBatch { source: TableRef, output: TableRef, buckets: i32,
sql: String }` (serde tag `"microbatch"`, `core/src/transforms.rs:62`) rides
the transforms concern wholesale: registration is `POST /admin/transforms`
with the new body, `on_input_commit: true` and/or a cron `schedule` picks the
trigger, and list/get/delete/run-history/manual-run/ad-hoc all work unchanged
— `TransformDef`'s body enum is the only extension point (no `/admin/views`
sugar surface yet — see *Deferred from this slice* below). `to_job`
(`transforms.rs:75`) emits a new queue kind, `STREAM_MV_JOB_KIND = "stream_mv"`
(`core/src/stream_mv_job.rs`), carrying `StreamMvJob { source, output,
buckets, sql, run_id }`; `TriggerNode::resolve` gains a `MicroBatch` arm
(`inputs = [source]`, `output = Some(output)`) so define-time cycle rejection
and the commit-seam matcher cover MV→MV chains for free — a source commit
fires a data-triggered MV def exactly like any other transform, debounced the
same way. `validate_transform_def` rejects `buckets < 1`, an empty `sql`, and
`source == output` (a self-consuming MV) at define time; whether `source` is a
**declared log stream table** is validated later, at delta-read time, as a
deterministic worker abandon — not at define time (the memory adapter has no
`TableRef → table_id` mirror to resolve against, and loom's registers
routinely accept defs whose physical tables land later). **v1 sources are
declared log tables only** — CDC sources are deferred (see below); MV outputs
are themselves declared log tables, so composition stays closed.

**The watermark and its CAS are the whole exactly-once story.** A new
`stream.mv_watermark` table (migration `0042_mv_watermark.sql`, PK `(mv,
source_table_id, bucket)`) tracks, per micro-batch standing query and source
bucket, the next offset to read. It is keyed by `mv_key(output)` —
`"{schema}.{name}"` of the **output**, not the def name (`core/src/stream.rs:151`)
— so the watermark survives a def rename/redefine exactly when the output
table is kept (which is exactly when resuming is correct). Every watermark key
is named by a live micro-batch def: ad-hoc (nameless) micro-batch runs are
**rejected at the admin route** (`POST /admin/transforms/run`, #627), and the
CAS itself refuses any advance whose key no live def names (the def-existence
guard below). Complementing that key↔def guard, an output table is claimed by
**at most one** micro-batch def: `define_transform` refuses a second,
differently-named `MicroBatch`/`MicroBatchJoin` def over an already-claimed
output (#644, `refuse_shared_mv_output` in the postgres adapter, mirrored in the
memory fake and certified by the shared `transforms_contract`). Same-name
redefinition (the upsert/resume path) still passes. This one-output↔one-def
invariant is exactly what makes the *unqualified* `mv_key(output)` watermark
deletes in `delete_transform` and `reconcile_mv_watermarks` correct — no
surviving def can hide a live cursor behind a deleted or redefined def's key, so
deleting one def can never re-materialize another from offset 0. A fresh MV is
bootstrapped at registration to its source's
earliest surviving offset (see the registration-bootstrap section below), so an
absent row is not the fresh-MV case. The core `MvWatermarks` trait
(`mv_watermarks`/`advance_mv_watermark`, `stream.rs:173`/`:181`) is implemented
by the memory fake, a postgres adapter (`pg_mv_watermarks`/
`pg_advance_mv_watermark`, `postgres/src/stream.rs`) — the CAS takes a
`&mut PgConnection` so its def-existence guard runs on the same transaction; the
branched CAS statement stays `AssertSqlSafe` while that guard is a compile-time
`query_scalar!` (committed `.sqlx`) — and a shared testkit contract.
The advance is a plain CAS: `update ... set next_offset = $to where ... and
next_offset = $from` (insert-where-absent when `from = 0`); **zero rows
affected is a `Conflict`**, and because the advance runs inside the same
Postgres transaction as the output commit (below), a lost CAS rolls the whole
commit back — no partial effect ever lands. The gapless per-bucket offset
substrate (slice 0) is what makes the CAS bounds derivable rather than
tracked: offsets in a bucket commit in order, so for every bucket with delta
rows `min(loom_offset) == watermark` and `max(loom_offset) + 1` is the new
watermark — the worker computes `WatermarkAdvance { bucket, from, to }`
straight off the fetched delta's framing (`framing_bounds`,
`worker/src/stream_mv.rs`), no separate bookkeeping RPC.

**The delta read is the framed files∪inline read, offset-filtered.** A new
internal Flight ticket, `MvDeltaTicket { mv, schema, name }`
(`engine-wire/src/flight.rs`, `deny_unknown_fields` keeps it disjoint from
every other ticket shape via its required `mv` field), dispatches to
`mv_delta_scan` (`engine-serving/src/mv_delta.rs:49`) — the same
`files_with_stats` + `read_files_as_batches` ∪ `inline_live_batch_full` union
`consolidate_stream` reads, under the same per-table advisory lock
(`lock_table`) so a flush racing the read cannot double-read or drop rows. Each
tier is registered **only if it exists** (#436): `read_files_as_batches` bottoms
out in `catalog.load_table`, which fails for a table that has never been flushed
to Iceberg — and *every* micro-batch MV output is inline-only until its
byte-threshold flush fires, so calling it unconditionally made a fresh MV output
unreadable as a delta **source**. A downstream MV chained onto one therefore
wedged until the upstream happened to flush. Now an absent file tier is skipped,
an absent inline tier is skipped, and a source with neither returns an empty
batch under the authoritative framed schema — mirroring `build_serving_provider`'s
tier union (`#iss-serving-empty-table-not-found`). Chained MVs compose with no
flush in between, which the slice-5 composability e2e now asserts directly (its
explicit `flush_table` workaround is deleted).
It resolves the source table, requires a declared `kind = 'log'` stream table
(anything else — an unknown table or a CDC/batch source — is a deterministic
`"mv delta: ..."`-prefixed error the worker maps to an abandon, never a
retry), reads the watermark map, and runs one DataFusion pass: project user
columns plus `loom_change_kind`/`loom_bucket`/`loom_offset`, filter
`OR`-per-bucket `loom_bucket = b AND loom_offset >= from_b` (`from_b = 0` for
buckets absent from the map), order by `(loom_bucket, loom_offset)`. The
framing columns ride the wire deliberately — this is an internal data-plane
read, not a logical one — and the worker strips them (`strip_framing`) before
registering the delta under the source's table name in a fresh DataFusion
session; the MV's authored SQL never sees `loom_*` columns.

**The commit is one transaction: land, advance, mark succeeded.** After
running the standing query's SQL over the stripped delta, the worker calls a
single `EngineControl::CommitMicroBatch` RPC. On the engine side,
`inline_append_mv` (`postgres/src/iceberg_inline.rs:984`, a thin wrapper
widening `inline_append_decl` with an `Option<&MvCommit>` extra) does, on ONE
Postgres transaction:

1. Inline-lands the result under `StreamDecl::Log(buckets)` — the output is
   declared a log stream table in the same tx as its first write (existing
   `reconcile_stream_mode` guards apply: a pre-existing batch table as output
   is `Validation`, a bucket-count mismatch is `Conflict`); every row is
   stamped `+I` with a fresh `(bucket, offset)`.
2. Fires the byte-trigger flush arm and `pg_fire_data_triggers` for the
   output table — **this is composability**: an MV's output commit is itself
   a commit-that-writes-new-data, so a second MV (or any other data-triggered
   transform) reading the first's output fires automatically, with no special
   MV-to-MV wiring.
3. `pg_advance_mv_watermark` CAS-advances every touched bucket; a lost CAS
   aborts the whole transaction.
4. `pg_mark_run_succeeded` stamps the driving `TransformRun`, exactly as
   `CommitTransform` does.
5. Emits a lineage event: inputs `[source]`, outputs `[output]`, payload
   `{"sql", "mv", "offsets": {bucket: {"from", "to"}}}` — the consumed offset
   range is durable provenance.

**Superseded runs are a named, benign outcome.** Because the queue is
at-least-once, a retried or duplicate micro-batch run re-reads the delta from
the *committed* watermark; if a concurrent run already covered it, the CAS
returns `Conflict`, the whole commit transaction rolls back (no duplicate
output, no partial watermark move), and the worker abandons the job with
`"superseded: watermark advanced concurrently (a newer run covers this
delta)"` — deterministic, never retried, and correct: the covering run already
produced the rows, and debounce guarantees any still-unprocessed tail already
has a queued run.

**Empty output has two distinct, both-atomic shapes.** A truly empty delta
(a debounced spurious wakeup — no rows at all) commits empty `ipc` and empty
advances: the engine lands nothing, declares nothing, and just marks the run
succeeded (`snapshot_id` absent) — a cheap no-op. A **filtering MV** — a
non-empty delta whose SQL keeps zero rows — is a different case handled
explicitly, not folded into the no-op: it still carries the (non-empty)
per-bucket `WatermarkAdvance`s derived from the delta's framing, with empty
`ipc`. The engine's `commit_micro_batch` branches on `ipc.is_empty()`
independently of whether advances are present: with advances it still
CAS-advances the watermark and marks the run atomically (else the consumed
delta would reprocess forever on every subsequent trigger); with no advances
it only closes the run. Either way nothing is landed or declared when `ipc` is
empty.

**Delta-decomposability is the correctness contract, not an implementation
detail.** v1 micro-batching is honestly framed as **approximate** continuous
query semantics — re-execution over deltas, not true incremental operators. It
converges to the batch-equivalent result exactly for queries where
`Q(Δ₁ ∪ … ∪ Δₙ) = Q(Δ₁) ∪ … ∪ Q(Δₙ)`: row-wise map / filter / projection.
Whole-history aggregations are **not** batch-equivalent under this contract —
they would need retract-correct (`−U`/`+U`-emitting) MV output and
per-operator state, which is exactly what's deferred (see below). The
worker-fixture convergence test drives an MV through multiple micro-batches
(including a flush between them) and asserts the result matches the same SQL
run once over the whole source.

**Because MV outputs are declared log stream tables, they are subscribable for
free.** This slice imports no subscribe code and depends on none — an MV's
output is a plain declared log stream table, so it gets subscribability
structurally: its inline rows carry `loom_change_kind = '+I'`, `loom_bucket`,
and gapless `loom_offset` from `0`, and flushed Parquet keeps that framing via
the existing `include_framing` derivation. **Subscribe / tail feed** (above)
serves both CDC tables' changelogs and log tables' offset-framed base rows
(#429), so an MV output — a plain declared log stream table — is subscribable
directly (reading its base rows, no changelog union) with zero additional work
in this slice.

**Retention: the MV read-position floor, and what it does not cover.**
`gc_table` is no longer watermark-unaware — for a table that is an MV **source**
its reclaim is bounded by the per-bucket **`mv_floor`** (the minimum committed
`stream.mv_watermark` `next_offset` across every MV reading the source, an absent
row — including a registered-but-never-run MV — counting as `0`), so a lagging
MV's end-capped source bytes are **held on disk** instead of being destroyed
while it is behind; the hold is counted (`GcSummary.held_by_mv_floor`) and a
warning names the per-bucket laggard, and deleting the MV's transform def deletes
its watermark rows (releasing the floor) as the escape hatch. See engine's **GC**
section for the full guard.

**Registration bootstraps the floor to the source's surviving offsets
(`#iss-mv-register-below-reclaimed-floor`, this PR).** A newly registered
micro-batch MV no longer floors at `0` and silently under-reads a source whose
low offsets are already gone. `define_transform` now takes `lock_key(source)` at
the top of its transaction — the same per-table key GC/flush/consolidate
serialize under — and **bootstraps** the MV's `stream.mv_watermark` rows to the
source's earliest surviving `(bucket, min(loom_offset))` per bucket (rounded
**down**), recorded in a new `start_offset` column (migration `0045`). That
shared lock closes the window in which the floor read and GC's reclaim could
otherwise straddle a registration. Because a bootstrap can seat a watermark
*below* a bucket's first delta, the watermark CAS was relaxed to accept an
undershooting start (`next_offset <= from`) and monotonicity is now
**structural** — a kind-agnostic `to <= from => Validation` precondition in both
backends refuses any non-advancing write. A redefinition that **moves an MV's
source** but keeps its output releases the watermark rows the MV held on its
**prior** source, so a stale reader can no longer floor a source the MV no
longer reads — completing the registration→watermark reconciliation alongside
the output-change release already documented above.

**A run that outlives its def is refused, not merely cleaned up after (#627).**
The admin-path reconciliation above deletes an MV's watermark rows in the same
transaction as the def, but leaves one racy gap: a micro-batch run already in
flight — or a job still sitting in the queue — whose watermark CAS commits
*after* its def was deleted (or redefined away). Such a run would re-insert rows
under a now-defless key, resurrecting the output table and re-materializing the
whole source on top of it, and flooring the source forever at a key no def
points to. `advance_mv_watermark` now **guards on def existence in both
backends**: an advance whose `mv_key` is named by no live `microbatch`/
`microbatch_join` def returns `Validation` (an honest message — not the
`Conflict` the worker surfaces as "superseded"), and because the CAS runs inside
the output-commit transaction, that `Validation` rolls the whole commit back —
so a queued job that outlives its def re-creates no output table, lands no
duplicate rows, and leaves no defless "ghost" watermark. Paired with rejecting
ad-hoc micro-batch runs at the admin route, this makes "every watermark key is
named by a live def" a **structural** invariant rather than best-effort. (A
distinct admin-path defect remains out of scope for this in-flight-race fix:
because a watermark key is the *output* and `delete_transform` keys deletion by
output alone, two defs sharing one output would let deleting either wipe the
other's watermarks — filed as #644, needing its own design.)

**That GC tier is byte-retention defense, not hole-freedom** — read the
distinction before relying on it. GC only reclaims **end-capped** rows
(`end_snapshot <= H`), whereas a micro-batch delta reads **live** rows at the
**current** snapshot (`mv_delta_scan`): an end-capped row is already invisible to
the MV before GC touches it, so `gc_table` could never have taken a row an MV
could still read. The starvation is created by whichever path **end-caps** offsets
the MV has not consumed — those rows leave the MV's delta immediately, and no
GC-tier guard can bring them back.

**The end-cap side now ships too (#443).** Every end-cap primitive in the mirror
requires an explicit **`EndCapIntent`** (`postgres/src/mv_floor.rs`) and calls
`guard_end_cap` on the caller's transaction: `Reframing` (the same rows are
re-projected at the same `(bucket, offset)` — flush, plain-coalesce compaction —
no floor consult), `Removing` (the offsets leave the live set — the floor is
consulted and a blocked removal refused, with the stable message prefix `mv-floor
refuses end-cap:`; this is the **default**, so a future retention path inherits the
guard structurally), and `Destroying { reason }` (deliberate destruction, bypassed
on purpose and logged — the catalog drop). On top of that seam, **three refusals**
remove the lossy paths outright:

- an **overwrite of a declared stream table is refused**
  (`pg_refuse_stream_target` on `overwrite_parquet_snapshot` and its consuming
  twin) — previously a delete-all (`overwrite_truncate`) end-capped every live file
  *and* every live inline row with no stream check, destroying a log table's whole
  offset range; the CDC consolidate fold, the only legitimate overwriter of a
  framed base, keeps its own private door (`overwrite_stream_base`);
- a **typed UPDATE/DELETE against a declared log table is refused**
  (`write_inline_delta` → `pg_stream_meta_for_typed_write`) — previously it wrote an
  unframed delta row, set `has_shadow`, and handed the table to the COW arm, which
  folds an offset-framed event log **by identity**;
- a **micro-batch MV over a CDC source is refused in both directions** — at
  registration (`define_transform`) and at declaration (`reconcile_stream_mode`);
  `mv_delta_scan` reads log sources only, so such an MV could never run and would
  pin its source at offset `0` forever. The two guards run in separate
  transactions, so a concurrent first CDC declaration and MV registration could
  once interleave past both and commit the wedged state; that race is now closed
  (#626). `reconcile_stream_mode`'s **first-declare arm** takes the per-table
  advisory lock `lock_key(table)` — the same key `define_transform` already holds
  for an MV source — re-reads the registry under it, and runs the CDC-over-MV
  refusal under the lock, so whichever of {first CDC declaration, MV registration}
  takes the key second blocks, then sees the winner's committed row and refuses.
  Both orderings converge to exactly one of the two existing. Steady-state appends
  (an already-declared table) take no lock and no longer scan `transforms.transform`
  per land. The whole exclusion lifts when CDC MV sources land (#555).

With those in place, **no production path can `Removing`-end-cap a declared log
stream table** — the refusals are the fix; the seam is the type-level constraint
future retention paths inherit. The CDC fold *is* a `Removing` end-cap, so it can
meet a floor: it pre-checks, and on a block it **skips and re-arms** (warn naming
the laggard MV, clear the consolidate trigger, `Ok(0)`) rather than erroring or
abandoning. Should an end-cap ever take offsets an MV has not read, the failure is
still loud rather than silent: the next micro-batch's delta starts **above** the
committed watermark, the derived CAS `from` no longer matches the stored
`next_offset`, and the commit **Conflict-aborts the run**. Retention should still
exceed the slowest MV's lag — an operational caveat shared with the subscribe
feed's own retention story (see `#fut-stream-consumer-offsets`).

**Manual repair: a legacy shadowed log table.** A declared log table carrying
`has_shadow` can only be one typed-mutated *before* the refusal above landed. It
**neither folds nor flushes** until an operator intervenes — `consolidate_table`'s
defensive `StreamKind::Log` arm warns and skips (never folds by identity) and
deliberately leaves the flag set, which keeps the non-CDC flush suppressed. Repair
by hand: inspect the unframed delta rows on `inline_<tid>` (NULL
`loom_bucket`/`loom_offset`), decide their fate, then clear the flag (`delete from
iceberg_mirror.shadow_flag where table_id = <tid>`).

Deferred from this slice, named so the register close-out can track them as
their own items:

- **True incremental operators / retract-correct aggregate MVs** —
  whole-history aggregations need `−U`/`+U`-emitting MV output (a
  CDC-flavored output table) and per-operator state; folds into the broader
  `#fut-stream-merge-aggregate` replace-vs-aggregate-engine split above.
- **CDC-table sources** — a CDC source's delta is its changelog (files ∪ full
  inline including `−U`); exposing event kinds to the MV SQL vocabulary is a
  follow-on. v1 sources are log tables only.
- **Multi-source MVs / stream-stream joins** — shipped as slice 5; see
  **Stream joins / delta-join analog** below.
- **Backfill/replay control** — no watermark-reset API or `from`-offset
  registration; v1 starts at the source's earliest surviving offset
  (bootstrapped at registration) and resumes from the committed watermark, so a
  rebuild means a new output table.
- **Parquet spill for oversized micro-batch outputs** — v1 output always
  lands on the inline tier (micro-batches are delta-sized by construction); a
  framed direct-Parquet output spill path is a follow-on.
- **Stats-pruned / streaming delta scans** — `mv_delta_scan` reads live files
  whole, the same posture as `consolidate_stream`; pruning by `loom_offset`
  file stats and streaming (non-collecting) execution are follow-ons under
  `#fut-transform-followups`.
- **Watermark-aware GC** — shipped: `gc_locked` holds reclaim of an MV source at
  the per-bucket `mv_floor`, and the end-cap-side half shipped too (#443) — the
  `EndCapIntent` seam plus the three write-path refusals (see the retention
  section above).
- **`/admin/views` sugar surface** — MVs register through the ordinary
  transforms admin surface in v1; a dedicated, MV-shaped admin surface is
  deferred.

## Stream joins / delta-join analog (slice 5)

A `TransformBody::MicroBatchJoin` (#420) is a micro-batch MV whose SQL joins a
source stream's watermarked **delta** against a second table's **folded current
state** — Fluss's delta-join shape on loom's grain — emitted as an enriched `+I`
log through slice-4's `CommitMicroBatch`, unchanged. It is *one new fetch* on the
slice-4 loop: no new RPC, proto, migration, job kind, or `.sqlx` change. The
watermark advances on the **source** only (the enrich state is read, never
consumed), so exactly-once effect, composability, and convergence are inherited
from the continuous-query slice.

- **Two flavors.** `MicroBatchJoin { source, enrich, on: Option<LookupOn>,
  output, buckets, sql }`. `on: None` is a **state-join** — the worker fetches
  B's full folded current state and registers it beside A's delta. `on: Some` is
  a **lookup-join** (the delta-join analog) — the worker extracts A-delta's
  distinct `source_col` values and fetches only B's rows whose `enrich_col` is in
  that set. Over `MAX_LOOKUP_KEYS` (10 000) distinct keys it falls back to the
  full-state fetch (a superset is always correct). Join state lives in storage,
  not the worker.
- **The enrich read.** `mv_enrich_scan` (engine-serving) serves a table's folded
  current state through `build_serving_provider` (CDC merge applied per the
  declared engine; files ∪ inline for log/plain tables) — a **logical** read, so
  `loom_*` framing is hidden. A `Some(col, keys)` key predicate becomes a typed
  `col IN (…)` filter above the merge view, coercing each JSON scalar to the
  column's Arrow type (Int32/Int64/Utf8 in v1). Carried by an `MvEnrichTicket`
  (`enrich_schema`/`enrich_name`/`key`/`keys`) on the extensible `EngineTicket`
  decode chain and `FlightTableClient::fetch_mv_enrich`; the worker registers the
  result beside the delta and runs the SQL. The ticket **is** the future seam a
  dedicated PK index (`#fut-stream-pk-index`) re-backs without touching the
  worker or SQL contract.
- **Live-but-empty enrich.** A join against a live-but-empty enrich table serves
  its declared schema with zero rows: `do_get_mv_enrich` sends the schema
  unconditionally (`FlightDataEncoderBuilder::with_schema`, since arrow-flight's
  encoder drops zero-row batches), `fetch_mv_enrich` surfaces it as
  `(SchemaRef, batches)`, and the worker registers an empty table — the INNER
  join yields zero rows, the run **succeeds**, and the watermark advances
  (instead of a terminal abandon).
- **Triggers & cycles.** `TriggerNode::resolve` lists both `source` and `enrich`
  as inputs, so an enrich commit debounce-wakes the MV (no-op through the
  empty-delta path if the source has nothing new) and an enrich-edge cycle is
  rejected at define time by the existing cycle check. Join-MV outputs compose
  into downstream plain MVs.
- **Error taxonomy.** Deterministic refusals (unknown enrich table, missing/
  non-coercible key) carry a stable `"mv enrich:"` message prefix → engine
  `failed_precondition` → worker **abandon**; transient wire/serving faults stay
  unprefixed → **retry** with backoff. Mirrors slice-4's `"mv delta:"` mechanism.
- **Control-RPC error taxonomy.** A separate, *typed* contract governs the five
  queue-driven `EngineControl` maintenance RPCs (`flush_table`, `gc_table`,
  `sweep_orphans`, `build_vector_index`, `consolidate_stream`, #704):
  `ControlPlaneError::Validation` crosses the wire as gRPC `invalid_argument`,
  is decoded back to `Validation` by `GrpcQueueClient::maintenance_status`, and
  the worker's `classify_wire_failure` **abandons**; `NotFound` likewise.
  `Conflict` (a lost CAS) and every opaque `Backend` fault **retry** with
  backoff. Unlike the bullet above, dispatch keys off `tonic::Code`, never the
  refusal text — the stable `"physical schema disagrees:"` prefix on a flush
  refusal is for the operator reading the abandon log, not for the worker's
  decision. `consolidate_stream` only carries a class for faults
  `engine-serving` raises as its own typed `EngineServingError` variants
  (mapped by `serving_status`); every `ControlPlaneError` `consolidate_table`
  encounters along the way is flattened by `to_serving`
  (`engine-serving/src/serving.rs:83`) to `EngineServingError::Engine` →
  `internal`, so a Validation/NotFound originating inside consolidation's own
  Postgres reads does not survive as a class on this one RPC. **Carve-out:**
  `Conflict → retry` is the rule for these five RPCs only — the MV commit
  plane goes the other way: `commit_micro_batch`'s `Conflict` (a stale
  watermark CAS) is abandoned by `worker/src/stream_mv.rs:256`, because there a
  lost CAS means a newer run already covered the delta and retrying would only
  race the same conflict again.
- **Correctness contract.** Processing-time enrichment: each source event joins
  B's state *as of that micro-batch's execution* (Flink lookup-join / Fluss
  delta-join semantics), not an event-time temporal join — a B update enriches
  **subsequent** batches only; already-emitted rows are never retracted.
  Keyed ≡ full-fetch for the supported equijoin pattern (`on` is a documented
  contract, not parsed against the SQL). Retract-correct bilateral joins
  (`#fut-stream-incremental-join`), a dedicated PK index (`#fut-stream-pk-index`),
  event-time/temporal joins, delta×delta windowed joins, N-way enrichment, and
  self-enrichment (`source == enrich`) stay deferred.

## Known gaps

- `#fut-stream-merge-aggregate` — only the *replace-class* merge engines
  (LastRow / FirstRow / Versioned) are built; the *aggregate-class* engines
  (Aggregation per-column sum/max/min/count + PartialUpdate last-non-null field
  merge) are deferred — see *Merge engines*.
- `#fut-stream-partitioning` — log-table bucketing is within-batch
  round-robin with no cross-batch balancing cursor, and CDC bucketing has no
  richer/two-level sharding beyond a fixed `hash(identity) % bucket_count`.
- `#fut-stream-arrow-log` — no Arrow log on object storage; the changelog is
  Iceberg/Parquet only.
- `#fut-stream-feed-pruning` — the feed's per-bucket resume predicate filters
  above `GovernedTableProvider`'s full-table inner scan; pushing it into the
  mirror provider's stat-pruning scan would skip already-consumed changelog
  files by Parquet stats.
- `#fut-stream-consumer-offsets` — the subscribe cursor is client-held and the
  server is stateless; a server-side `__consumer_offsets` checkpoint registry
  (and the durability-based flush watermark it enables) is deferred.
- **`#fut-stream-bulk-append-notify` — closed by #731, both halves.** The anchor
  is kept because other entries reference it. It used to record that the subscribe
  wakeup `pg_notify` fired only on the **inline** append path, so a
  direct-to-Parquet bulk landing (a batch over `inline_byte_limit`) committed no
  notify — which cost a **log** table sub-second freshness (a blocked
  `await_changelog` still caught the write, but on its poll-fallback timer) and
  made a **CDC** table's bulk-landed rows **permanently invisible** to the feed,
  not merely delayed, because the feed (`changelog_feed_scan_at`) reads exactly
  two tiers and base-table Parquet is neither. Both halves are fixed on the same
  commit: `land_parquet_stream` now dual-writes `<base>__changelog` on the base
  append's own transaction and fires `pg_notify_changelog` on it before commit,
  for log and CDC alike — see *Framing columns and bucket assignment* →
  **Both landing tiers now reach the changelog**.
  - **Already-landed bulk CDC rows are not backfilled.** CDC rows that were
    bulk-landed before this fix stay absent from the changelog, and therefore from
    the feed, permanently: nothing in the tree can replay them. Their base Parquet
    carries the right `loom_change_kind`/`loom_bucket`/`loom_offset`, but there is
    no path that reads a base file and projects it into the changelog — the feed's
    union deliberately does **not** grow a third tier over the base's files, since
    `consolidate_stream` rewrites the base. **Re-landing is not a backfill
    either**: a re-land allocates a *fresh* offset run, so it appends the rows to
    the base a **second** time and delivers them to the feed as `+I` at the new
    offsets — never at the offsets the original land consumed, which stay holes in
    the changelog's sequence forever. (The duplicated base copies carry identical
    values, so the per-identity fold returns the same current-state row whichever
    copy it ranks first under any merge engine; the wart is feed fidelity, not
    current state.) Same shape as #700's unrepaired-data note below, except that
    there re-landing *is* the remedy.
  - **A bulk CDC land is now a producer of changelog files.** That has two honest
    consequences the fix's own blast-radius argument omitted. First, compaction:
    `write_mirror`'s commit tail evaluates the event-driven auto-trigger
    (`maybe_enqueue_compact`) on **whatever table it just committed**, so the
    changelog leg reaches it too — but the trigger's eligibility query skips any
    table a `stream.stream_table` row points at via `changelog_table_id`, so no
    `compact_table` job is enqueued for `<base>__changelog` today (pinned by
    `changelog_table_skips` in `//src/control-plane/postgres:compact-trigger`,
    which carries a positive control so the skip assertion cannot go
    self-satisfying). What *does* change is the file population itself: bulk lands
    now add one changelog file per land, growing
    exactly the small-file set **#480** (changelog/stream small-file compaction, in
    flight) exists to compact. Whoever lands #480 should read the two slices
    together — bulk lands are a new changelog-file source that did not exist when
    #480 was specced. Second, orphans: a lost CAS rolls the whole attempt back
    after the Parquet is already written (every landing path writes Parquet
    pre-tx), so a retry now orphans Parquet under the **changelog's** location as
    well as the base's. That is the same orphan class the base leg already
    produced, and **`gc_table` is not its reclaimer** — `gc_table` only reclaims
    *mirror-referenced* end-capped bytes, and a rolled-back attempt projected no
    mirror row at all. The reclaimer is `sweep_orphans`
    (`postgres/src/orphan_sweep.rs`), which LISTs the whole warehouse and diffs it
    against every mirror-referenced path, so it already covers the changelog's
    location without being addressed at that table — no new reclamation gap, just
    a second location that can accrue the same orphans.
- `#iss-iceberg-create-outside-tx-framing` / `#iss-batch-land-routes-blind-to-concurrent-declare`
  — **both halves closed** (#623 by PR #679, #624 by this PR). The mirror-row race was
  already guarded; #623 closed the Iceberg-create race by committing the mode claim
  before any physical work, and #624 closed the remaining gap — a batch land whose
  claim observes a concurrent declaration now re-routes onto the stream path instead of
  baking in a stale batch-vs-stream decision (see *Declaration* above). What remains
  true: `ensure_iceberg_table`'s create still runs outside the landing transaction — an
  object-store create cannot join one — but it no longer encodes a contested decision,
  because `claim_stream_mode` commits the mode first and the route is chosen from that
  committed answer.
- `#iss-mv-cdc-declare-register-race` — the MV/CDC mutual exclusion is guarded
  from both sides; `define_transform` now takes the source's per-table lock, but
  the ingest declaration path does not yet, so a concurrent `?mode=cdc` write and
  `define_transform` can still interleave into an MV that can never run over a
  CDC source.
- `#iss-mv-floor-holds-pre-declaration-files` — **closed by #625.** A
  stream/CDC declaration over a table that already holds data files or inline
  rows is now refused at the primitive (`pg_refuse_declare_over_data`), so
  this hold-forever case is unreachable for routine pre-declaration data; the
  NULL-`loom_offset`-stat hold in `iceberg_gc::victim_data_files`/
  `delete_end_capped_inline_rows` remains only as a fail-safe for genuinely
  corrupt or absent stats.
- **#700 — closed.** The direct-write bulk Parquet stream path used to bucket CDC rows
  round-robin (`row % bucket_count`) via its own separate framing primitive, while
  `inline_append` hashed the declared identity (`stable_hash(identity_cell) %
  bucket_count`, see *Framing columns and bucket assignment* above). A CDC land above
  `inline_byte_limit` could therefore scatter one identity's events across buckets; because
  `loom_offset` is a per-bucket sequence and the consolidate fold
  (`engine-serving/src/consolidate.rs`) is `partition by <identity> order by loom_offset`,
  that could fold to the wrong current row. The fix deleted that separate primitive and
  routed both landing tiers through one shared primitive, `assign_row_framing` /
  `assign_row_framing_with_meta`, whose per-row bucket math is the single `bucket_for_row`
  both tiers reach, so the two tiers cannot drift apart again. The fix deliberately did
  **not** do two things; one of them has since been closed too:
  - **Already-landed round-robin CDC Parquet is not repaired.** Still true. Nothing in the
    tree can detect or re-bucket rows that were mis-bucketed before this fix landed —
    compaction skips stream tables, so it will not fix them either. **Re-landing the
    affected rows is the remedy**: land them again (now through the shared,
    correctly-hashing primitive) so their events collect into the right bucket. Since #731
    such a re-land *also* dual-writes those rows into the changelog, so it is the one way
    a pre-#731 bulk-landed CDC row reaches the feed at all — at the re-land's fresh
    offsets, not its original ones.
  - **Bulk CDC rows reaching the changelog feed — closed by #731**, on the seam #700 left
    for it. #700 shipped with `land_parquet_stream` writing only the base table and never
    calling `pg_notify_changelog`, so a bulk-landed CDC row was in neither feed tier; the
    shared `assign_row_framing` primitive was shaped so the changelog dual-write could be
    added once, in one place, without forking the bucket-assignment logic again, and that
    is exactly how it landed — see the `#fut-stream-bulk-append-notify` entry above and
    *Framing columns and bucket assignment* → **Both landing tiers now reach the
    changelog**. Rows bulk-landed *before* #731 are still not backfilled.
- **#701 — closed.** `SqlCatalog::drop_table` still takes no lock against an in-flight
  land, and the landing commit still re-resolves its target by name, so a land that
  began before a drop would otherwise have its files projected under a later, possibly
  stream-declared, `table_id`. Closed not by locking but by a `TableWitness` pinned
  outside every retry loop (`CommitExtras::expect_table`) that refuses such a commit
  with a terminal `Conflict` instead of silently projecting under the wrong
  incarnation — see [control-plane.md](control-plane.md) → *Catalog and the Iceberg
  mirror*.

Two residuals noted during review, not yet tracked as separate register
items: `consolidate_stream`'s pre-lock metadata reads (`stream_meta`,
`live_table_id`) are not re-validated once the advisory lock is held —
benign today since a CDC table's kind/identity never change post-declaration,
but would matter if a future change let declaration race live traffic; and
the consolidate-lock regression test proves the lock is taken and blocks
sequentially, but does not fixture a genuine concurrent flush-vs-consolidate
race (structural correctness only, not an interleaving test).
