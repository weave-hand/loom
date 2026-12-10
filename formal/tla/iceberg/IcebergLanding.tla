---- MODULE IcebergLanding ----
\* overwrite_with_cap (non-framed, non-empty branch) racing a first stream declare
\* (land_parquet -> claim_stream_mode) on a table with no mirror row yet.
EXTENDS Naturals
CONSTANTS Bugs

VARIABLES mirrorRow, streamDeclared, ice, owPc, stPc, badCommit
vars == <<mirrorRow, streamDeclared, ice, owPc, stPc, badCommit>>

Init == /\ mirrorRow = FALSE /\ streamDeclared = FALSE /\ ice = "none"
        /\ owPc = "start" /\ stPc = "start" /\ badCommit = FALSE

\* overwrite_with_cap: pg_refuse_stream_target on its own pooled connection (pre-flight)
OwPreflight == /\ owPc = "start"
               /\ owPc' = IF streamDeclared THEN "refused" ELSE "checked"
               /\ UNCHANGED <<mirrorRow, streamDeclared, ice, stPc, badCommit>>

\* append_parquet_snapshot -> ensure_iceberg_table(include_framing=false)
OwEnsureIce == /\ owPc = "checked"
               /\ ice' = IF ice = "none" THEN "unframed" ELSE ice
               /\ owPc' = "ensured"
               /\ UNCHANGED <<mirrorRow, streamDeclared, stPc, badCommit>>

\* commit tx (append_batches_with_extras / commit_mirror). Current code: NO in-tx
\* stream re-check on this branch ("preflight_only"). Fixed variant re-checks in-tx.
OwCommit == /\ owPc = "ensured"
            /\ IF streamDeclared /\ "preflight_only" \notin Bugs
               THEN /\ owPc' = "refused"
                    /\ UNCHANGED <<mirrorRow, badCommit>>
               ELSE /\ owPc' = "committed"
                    /\ mirrorRow' = TRUE
                    /\ badCommit' = (badCommit \/ streamDeclared \/ ice = "framed")
            /\ UNCHANGED <<streamDeclared, ice, stPc>>

\* claim_stream_mode: ensure_table_witnessed + reconcile_stream_mode in one tx
StClaim == /\ stPc = "start"
           /\ IF mirrorRow /\ ~streamDeclared
              THEN /\ stPc' = "refused"     \* cannot convert existing batch table
                   /\ UNCHANGED <<mirrorRow, streamDeclared>>
              ELSE /\ stPc' = "claimed"
                   /\ mirrorRow' = TRUE
                   /\ streamDeclared' = TRUE
           /\ UNCHANGED <<ice, owPc, badCommit>>

\* land_parquet_stream -> ensure_iceberg_table(include_framing=true)
StEnsureIce == /\ stPc = "claimed"
               /\ ice' = IF ice = "none" THEN "framed" ELSE ice
               /\ stPc' = "ensured"
               /\ UNCHANGED <<mirrorRow, streamDeclared, owPc, badCommit>>

StCommit == /\ stPc = "ensured"
            /\ stPc' = IF ice = "framed" THEN "committed" ELSE "failed"
            /\ UNCHANGED <<mirrorRow, streamDeclared, ice, owPc, badCommit>>

Next == OwPreflight \/ OwEnsureIce \/ OwCommit \/ StClaim \/ StEnsureIce \/ StCommit
Spec == Init /\ [][Next]_vars

TypeOK == /\ mirrorRow \in BOOLEAN /\ streamDeclared \in BOOLEAN
          /\ ice \in {"none", "framed", "unframed"} /\ badCommit \in BOOLEAN

\* Safety: a framing-unaware overwrite never commits onto a declared stream table.
NoUnframedCommitOnStream == ~badCommit
\* Specificity: the overwrite is refused only when the table really is a stream table.
NoFalseRefusal == owPc = "refused" => streamDeclared
\* Specificity: the stream claim is refused only when a batch mirror row already exists.
StreamRefusedOnlyOnBatch == stPc = "refused" => (mirrorRow /\ ~streamDeclared)
====
