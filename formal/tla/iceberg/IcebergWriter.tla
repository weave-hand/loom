---- MODULE IcebergWriter ----
\* Faithful model of commit_append_with_retry (iceberg_writer.rs:91) driving
\* CommitExtrasCatalog.update_table -> SqlCatalog::do_update_table
\* (commit_mirror.rs:263): stage_commit (object-store, BEFORE begin: fresh
\* load_table + commit.apply requirement check + write staged metadata) then ONE
\* Postgres tx doing pointer CAS (WHERE metadata_location = staged current) +
\* mirror projection + lineage extras; on lost CAS the tx is rolled back and
\* CatalogCommitConflicts propagates; the retry loop sleeps, reloads the table
\* and re-stages the SAME data files, bounded by COMMIT_MAX_RETRIES.
EXTENDS Naturals, FiniteSets

CONSTANTS Writers, MaxRetries, Bugs

VARIABLES ptr,        \* catalog metadata_location version (CAS target)
          files,      \* data files live in the current table metadata
          lineage,    \* lineage rows persisted per writer
          pc, base, baseFiles, staged, attempt

vars == <<ptr, files, lineage, pc, base, baseFiles, staged, attempt>>

Init ==
  /\ ptr = 0 /\ files = {}
  /\ lineage = [w \in Writers |-> 0]
  \* attempt 0 reuses the already-loaded table (caller loaded it at version 0)
  /\ pc = [w \in Writers |-> "stage"]
  /\ base = [w \in Writers |-> 0]
  /\ baseFiles = [w \in Writers |-> {}]
  /\ staged = [w \in Writers |-> 0]
  /\ attempt = [w \in Writers |-> 0]

Conflict(w) ==
  /\ lineage' = IF "lineage_outside_tx" \in Bugs
                  THEN [lineage EXCEPT ![w] = @ + 1] ELSE lineage
  /\ pc' = [pc EXCEPT ![w] = IF attempt[w] < MaxRetries THEN "backoff" ELSE "failed"]

\* stage_commit: fresh load_table(current), commit.apply checks the
\* AssertRefSnapshotId requirement built from the writer's (maybe stale) base.
Stage(w) ==
  /\ pc[w] = "stage"
  /\ IF ptr = base[w] \/ "skip_cas" \in Bugs
       THEN /\ staged' = [staged EXCEPT ![w] = ptr]
            /\ pc' = [pc EXCEPT ![w] = "tx"]
            /\ UNCHANGED lineage
       ELSE /\ Conflict(w) /\ UNCHANGED staged
  /\ UNCHANGED <<ptr, files, base, baseFiles, attempt>>

\* begin; commit_mirror_in_tx: CAS UPDATE ... WHERE metadata_location = staged
\* current; mirror projection + lineage; commit (or rollback on rows_affected=0).
CommitTx(w) ==
  /\ pc[w] = "tx"
  /\ IF ptr = staged[w] \/ "skip_cas" \in Bugs
       THEN /\ ptr' = ptr + 1
            /\ files' = baseFiles[w] \cup {w}
            /\ lineage' = [lineage EXCEPT ![w] = @ + 1]
            \* tx.commit() may succeed server-side yet report an error
            /\ \E ok \in BOOLEAN :
                 pc' = [pc EXCEPT ![w] = IF ok THEN "done" ELSE "ambiguous"]
       ELSE /\ Conflict(w) /\ UNCHANGED <<ptr, files>>
  /\ UNCHANGED <<base, baseFiles, staged, attempt>>

\* sleep(commit_backoff) then catalog.load_table(ident): pick up winner's parent.
Reload(w) ==
  /\ pc[w] = "backoff"
  /\ base' = [base EXCEPT ![w] = ptr]
  /\ baseFiles' = [baseFiles EXCEPT ![w] = files]
  /\ attempt' = [attempt EXCEPT ![w] = @ + 1]
  /\ pc' = [pc EXCEPT ![w] = "stage"]
  /\ UNCHANGED <<ptr, files, lineage, staged>>

\* load_table / staging I/O / begin error (`?`) propagates as non-conflict.
IoError(w) ==
  /\ pc[w] \in {"stage", "tx", "backoff"}
  /\ pc' = [pc EXCEPT ![w] = "errored"]
  /\ UNCHANGED <<ptr, files, lineage, base, baseFiles, staged, attempt>>

\* Process crash at any await point outside the atomic PG commit.
Crash(w) ==
  /\ pc[w] \in {"stage", "tx", "backoff"}
  /\ pc' = [pc EXCEPT ![w] = "crashed"]
  /\ UNCHANGED <<ptr, files, lineage, base, baseFiles, staged, attempt>>

Next == \E w \in Writers :
          Stage(w) \/ CommitTx(w) \/ Reload(w) \/ IoError(w) \/ Crash(w)

Spec == Init /\ [][Next]_vars

TypeOK == /\ ptr \in Nat /\ files \subseteq Writers
          /\ \A w \in Writers : attempt[w] \in 0..MaxRetries

\* Safety: no committed append is lost by a concurrent writer.
NoLostAppend == \A w \in Writers : pc[w] \in {"done", "ambiguous"} => w \in files

\* Safety: lineage persists exactly once, only with the winning snapshot.
LineageExactlyOnce ==
  \A w \in Writers : /\ lineage[w] <= 1
                     /\ (lineage[w] = 1 <=> w \in files)

\* Specificity: with |Writers| <= MaxRetries+1, a conflict can only be caused by
\* another writer's real commit, so nobody exhausts retries (no false failure).
NoSpuriousFailure == \A w \in Writers : pc[w] # "failed"
====
