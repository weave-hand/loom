---- MODULE CowConsolidate ----
\* COW consolidate (consolidate_cow_locked) vs concurrent shadow-delta writers
\* (no per-table lock) vs flush_table (takes the same per-table advisory lock).
EXTENDS Naturals, FiniteSets

CONSTANTS Bugs

Deltas  == {1, 2}          \* shadow rows (+U / -D / tombstone)
Appends == {3}             \* plain inline append (flushable)
Rows    == Deltas \cup Appends

VARIABLES
  live,        \* committed live inline rows (end_snapshot is null)
  wpc,         \* per-delta writer pc: "idle" | "flagged" | "done"
  hasShadow,   \* iceberg_mirror.shadow_flag row present
  lock,        \* per-table advisory lock holder: "none" | "cons" | "flush"
  cpc,         \* consolidator pc
  cread,       \* rows the fold read (row_ids)
  retired,     \* rows end-capped by the consuming overwrite
  folded,      \* rows folded into the new base
  fpc,         \* flush pc
  fread,       \* flush read set
  flushedShadow, \* a shadow row was appended to the file tier (corruption)
  refused      \* flush read-set guard fired

vars == <<live, wpc, hasShadow, lock, cpc, cread, retired, folded, fpc, fread, flushedShadow, refused>>

Init ==
  /\ live = Appends
  /\ wpc = [d \in Deltas |-> "idle"]
  /\ hasShadow = FALSE
  /\ lock = "none"
  /\ cpc = "idle"
  /\ cread = {}
  /\ retired = {}
  /\ folded = {}
  /\ fpc = "idle"
  /\ fread = {}
  /\ flushedShadow = FALSE
  /\ refused = FALSE

\* Writer tx step 1: set_has_shadow (insert .. on conflict do nothing).
WriterFlag(d) ==
  /\ wpc[d] = "idle"
  /\ hasShadow' = TRUE
  /\ wpc' = [wpc EXCEPT ![d] = "flagged"]
  /\ UNCHANGED <<live, lock, cpc, cread, retired, folded, fpc, fread, flushedShadow, refused>>

\* Writer tx step 2: the delta row becomes visible (commit). If a concurrent
\* clear_has_shadow_if_quiescent ran in between, the flag is gone (documented skew).
WriterCommit(d) ==
  /\ wpc[d] = "flagged"
  /\ live' = live \cup {d}
  /\ wpc' = [wpc EXCEPT ![d] = "done"]
  /\ UNCHANGED <<hasShadow, lock, cpc, cread, retired, folded, fpc, fread, flushedShadow, refused>>

\* consolidate_table COW arm: is_shadowed gate then lock_table.
ConsGate ==
  /\ cpc = "idle" /\ hasShadow /\ lock = "none"
  /\ lock' = "cons" /\ cpc' = "read"
  /\ UNCHANGED <<live, wpc, hasShadow, cread, retired, folded, fpc, fread, flushedShadow, refused>>

\* inline_live_batch_shadow: None => self-heal path; else read set.
ConsRead ==
  /\ cpc = "read"
  /\ cread' = live
  /\ cpc' = IF live = {} THEN "clear" ELSE "commit"
  /\ UNCHANGED <<live, wpc, hasShadow, lock, retired, folded, fpc, fread, flushedShadow, refused>>

\* overwrite_parquet_snapshot_consuming: fold + retire EXACTLY row_ids.
ConsCommit ==
  /\ cpc = "commit"
  /\ folded' = folded \cup cread
  /\ retired' = retired \cup cread
  /\ live' = IF "blanket_cap" \in Bugs THEN {} ELSE live \ cread
  /\ cpc' = "clear"
  /\ UNCHANGED <<wpc, hasShadow, lock, cread, fpc, fread, flushedShadow, refused>>

\* clear_has_shadow_if_quiescent (then reset_inline_trigger / clear_consolidate_trigger).
ConsClear ==
  /\ cpc = "clear"
  /\ hasShadow' = IF "unconditional_clear" \in Bugs THEN FALSE
                  ELSE IF live \cap Deltas = {} THEN FALSE ELSE hasShadow
  /\ cpc' = "done" /\ lock' = "none"
  /\ UNCHANGED <<live, wpc, cread, retired, folded, fpc, fread, flushedShadow, refused>>

\* flush_table: lock, gate on has_shadow, read inline_live_batch.
FlushRead ==
  /\ fpc = "idle" /\ lock = "none"
  /\ IF hasShadow
       THEN /\ fpc' = "done" /\ UNCHANGED <<lock, fread>>
       ELSE /\ lock' = "flush" /\ fread' = live /\ fpc' = "commit"
  /\ UNCHANGED <<live, wpc, hasShadow, cpc, cread, retired, folded, flushedShadow, refused>>

\* flush_locked: read-set guard shadow_rows_among, else drain the read set.
FlushCommit ==
  /\ fpc = "commit"
  /\ IF fread \cap Deltas # {} /\ "no_readset_guard" \notin Bugs
       THEN /\ hasShadow' = TRUE /\ refused' = TRUE
            /\ UNCHANGED <<live, flushedShadow>>
       ELSE /\ live' = live \ fread
            /\ flushedShadow' = (flushedShadow \/ fread \cap Deltas # {})
            /\ UNCHANGED <<hasShadow, refused>>
  /\ fpc' = "done" /\ lock' = "none"
  /\ UNCHANGED <<wpc, cpc, cread, retired, folded, fread>>

Next ==
  \/ \E d \in Deltas : WriterFlag(d) \/ WriterCommit(d)
  \/ ConsGate \/ ConsRead \/ ConsCommit \/ ConsClear
  \/ FlushRead \/ FlushCommit

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ live \subseteq Rows /\ cread \subseteq Rows /\ hasShadow \in BOOLEAN
  /\ lock \in {"none", "cons", "flush"}

\* Safety: no shadow delta is ever drained into the file tier by a flush.
NoShadowFlushed == ~flushedShadow

\* Safety: the consuming overwrite never retires a row it did not fold (no silent loss).
NoSilentLoss == \A r \in Deltas : (wpc[r] = "done" /\ r \notin live) => r \in folded \/ fread \cap {r} # {}

\* Specificity: flush refusal only fires when its read set really held a shadow row.
NoFalseRefusal == refused => fread \cap Deltas # {}

\* Specificity: plain appends with no writers active are never stuck behind a flag:
\* if no delta was ever written, has_shadow stays clear and a flush drains appends.
NoSpuriousShadow == (\A d \in Deltas : wpc[d] = "idle") => ~hasShadow /\ ~refused
====
