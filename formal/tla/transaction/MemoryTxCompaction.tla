---------------------------- MODULE MemoryTxCompaction ----------------------------
\* Faithful model of MemoryTx.compact_files staging + MemoryTx.commit's
\* compaction validate-then-apply under the four held locks.
\* Bugs = {}                       : sequential (per-op, apply-order) validation,
\*                                   i.e. the postgres register_files semantics.
\* Bugs = {"prestate_validation"}  : the CURRENT memory code — every staged
\*                                   compaction is validated against the
\*                                   PRE-commit live set, then all are applied.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Bugs

Tx   == {"T1", "T2"}
Orig == {"f1", "f2"}            \* pre-existing live files (expire domain)
Expires == (SUBSET Orig) \ {{}}
MaxStage == 2

VARIABLES live, produced, staged, phase, applyIdx, lock, staleApply, falseConflict

vars == <<live, produced, staged, phase, applyIdx, lock, staleApply, falseConflict>>

Covered(t, i) == UNION {staged[t][j] : j \in 1..(i-1)}

PreOK(t) == \A i \in 1..Len(staged[t]) : staged[t][i] \subseteq live
SeqOK(t) == \A i \in 1..Len(staged[t]) : staged[t][i] \subseteq (live \ Covered(t, i))
ValidOK(t) == IF "prestate_validation" \in Bugs THEN PreOK(t) ELSE SeqOK(t)

Init ==
  /\ live = Orig
  /\ produced = {}
  /\ staged = [t \in Tx |-> <<>>]
  /\ phase = [t \in Tx |-> "staging"]
  /\ applyIdx = [t \in Tx |-> 0]
  /\ lock = "none"
  /\ staleApply = FALSE
  /\ falseConflict = FALSE

\* MemoryTx.compact_files: pure staging push, no validation.
Stage(t, e) ==
  /\ phase[t] = "staging"
  /\ Len(staged[t]) < MaxStage
  /\ staged' = [staged EXCEPT ![t] = Append(@, e)]
  /\ UNCHANGED <<live, produced, phase, applyIdx, lock, staleApply, falseConflict>>

\* MemoryTx.rollback: drop staged state.
Rollback(t) ==
  /\ phase[t] = "staging"
  /\ phase' = [phase EXCEPT ![t] = "aborted"]
  /\ UNCHANGED <<live, produced, staged, applyIdx, lock, staleApply, falseConflict>>

\* commit: take the four locks, run the compaction Conflict guard before any mutation.
Validate(t) ==
  /\ phase[t] = "staging"
  /\ Len(staged[t]) >= 1
  /\ lock = "none"
  /\ IF ValidOK(t)
       THEN /\ lock' = t
            /\ phase' = [phase EXCEPT ![t] = "applying"]
            /\ applyIdx' = [applyIdx EXCEPT ![t] = 1]
            /\ UNCHANGED falseConflict
       ELSE /\ phase' = [phase EXCEPT ![t] = "aborted"]   \* Conflict, guards dropped
            /\ falseConflict' = (falseConflict \/ SeqOK(t))
            /\ UNCHANGED <<lock, applyIdx>>
  /\ UNCHANGED <<live, produced, staged, staleApply>>

\* commit apply loop: one staged compaction (expire named live files, add write).
ApplyOne(t) ==
  /\ lock = t
  /\ phase[t] = "applying"
  /\ applyIdx[t] <= Len(staged[t])
  /\ LET e == staged[t][applyIdx[t]] IN
       /\ staleApply' = (staleApply \/ ~(e \subseteq live))
       /\ live' = live \ e
       /\ produced' = produced \cup {<<t, applyIdx[t]>>}
  /\ applyIdx' = [applyIdx EXCEPT ![t] = @ + 1]
  /\ UNCHANGED <<staged, phase, lock, falseConflict>>

\* end of commit block: locks dropped, Ok(Some(snapshot)).
Finish(t) ==
  /\ lock = t
  /\ phase[t] = "applying"
  /\ applyIdx[t] > Len(staged[t])
  /\ phase' = [phase EXCEPT ![t] = "committed"]
  /\ lock' = "none"
  /\ UNCHANGED <<live, produced, staged, applyIdx, staleApply, falseConflict>>

Next ==
  \/ \E t \in Tx, e \in Expires : Stage(t, e)
  \/ \E t \in Tx : Rollback(t) \/ Validate(t) \/ ApplyOne(t) \/ Finish(t)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ live \subseteq Orig
  /\ lock \in Tx \cup {"none"}
  /\ phase \in [Tx -> {"staging", "applying", "committed", "aborted"}]

\* Safety: a compaction is never applied while any named expire target is
\* already non-live (contract: Conflict if any named file is not live).
NoStaleCompactApply == ~staleApply

\* Specificity: a commit is never rejected with Conflict when its compactions
\* are genuinely valid in apply order (no false alarm on normal compaction).
NoFalseConflict == ~falseConflict
=============================================================================
