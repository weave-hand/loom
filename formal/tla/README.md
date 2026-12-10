# TLA+ Protocol Models for Loom

Bounded explicit-state TLA+ models of Loom's concurrent and distributed protocols, checked with [`everystate`](https://github.com/mattzcarey/everystate) (TLC-compatible, no JVM needed).

## Running

```bash
formal/tla/check.sh              # run all 22 configs (~2 s)
formal/tla/check.sh Iceberg      # filter by path substring
```

Each `<Module>[_<tag>].cfg` starts with `\* EXPECT: pass` or `\* EXPECT: violation <Invariant>`. Passing configs verify the safe/fixed protocol; violation configs reproduce known bugs or planted mutations so every invariant stays honest.

## Models and findings

| Model | Loom code | Status | Findings / notes |
| --- | --- | --- | --- |
| `action/MultiStepCow` | `src/services/query-api/src/action.rs` | **Open finding** | Multi-step `Update`/`Delete` stages a copy-on-write `Overwrite` with no version check; concurrent committed writes between read and `write_steps` are silently dropped (`MultiStepCow_Bug.cfg`). |
| `queue/QueueLease` | `src/control-plane/{postgres,core,memory}/src/queue.rs` | **Open finding** | `complete`/`fail`/`heartbeat` update by `id` without checking `locked_by`/lease owner; a stale worker whose lease expired can clear a reclaiming worker's live lease (`QueueLease_Zombie.cfg`). |
| `iceberg/IcebergLanding` | `src/control-plane/postgres/src/iceberg_landing.rs` | **Open finding (#624)** | Non-empty ordinary overwrite checks stream-table mode only before its commit tx; a concurrent first stream declaration lets a non-stream overwrite land (`IcebergLanding_Bug.cfg`). Matches [#624](https://github.com/weave-hand/loom/issues/624). |
| `transaction/MemoryTxCompaction` | `src/control-plane/memory/src/transaction.rs` | **Open finding** | `MemoryTx::commit` validates all staged compactions against the pre-commit live set; two compactions in one tx naming the same file both apply and duplicate data (`MemoryTxCompaction_Bug.cfg`). |
| `ui/RunsTabGen` | `src/ui/src/net.rs`, `src/ui/src/main.rs` | **Open finding** | Row-select clears `tf_runs` without bumping `tf_runs_gen`; an in-flight `list_runs(A)` response passes the gen check and populates transform B's Runs tab (`RunsTabGen_Bug.cfg`). |
| `iceberg/IcebergWriter` | `src/control-plane/postgres/src/iceberg_writer.rs` | **Verified safe** | Append CAS retry + extras atomic in one PG tx (1,558 states); catches `skip_cas` and `lineage_outside_tx` mutations. |
| `engine/CowConsolidate` | `src/services/engine-serving/src/consolidate.rs` | **Verified safe** | COW consolidate / flush / shadow-delta writer protocol holds (261 states); catches missing read-set guard and cap mutations. |
| `standalone/StandaloneLifecycle` | `src/services/standalone/src/lib.rs` | **Verified safe** | Fan-out, drain, first-error-wins, and PG stop ordering hold (8,482 states); catches overwrite and skip-drain mutations. |
| `transforms/ReconcileStranded` | `src/control-plane/{postgres,memory}/src/transforms.rs` | **Verified safe** | Two-phase snapshot/sweep in `reconcile_stranded_runs` holds (2,094 states); catches omitting `running` from live set. |
