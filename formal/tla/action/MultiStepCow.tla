---------------------------- MODULE MultiStepCow ----------------------------
\* Multi-step UPDATE (govern_and_build_mutate: full-table read -> Overwrite post-image via
\* write_steps) racing a single-step UPDATE (run_mutate: per-identity CAS inline delta) and a
\* single-step INSERT (run_insert: Append via write_object).
\* Bugs = {"overwrite_no_cas"} == CURRENT CODE (write_steps Overwrite has no version guard).
\* Bugs = {} == hypothetical fix: Overwrite guarded by the table version observed at the read.
EXTENDS Naturals
CONSTANTS Bugs
Ids == {"a", "b", "c"}
Absent == 99
MaxRetry == 2

VARIABLES tbl, ver, tver, mPc, mSnap, mTver, sPc, sV0, sTries, iPc
vars == <<tbl, ver, tver, mPc, mSnap, mTver, sPc, sV0, sTries, iPc>>

Init == /\ tbl = [i \in Ids |-> IF i = "c" THEN Absent ELSE 0]
        /\ ver = [i \in Ids |-> 0]
        /\ tver = 0
        /\ mPc = "idle" /\ mSnap = tbl /\ mTver = 0
        /\ sPc = "v0" /\ sV0 = 0 /\ sTries = 0
        /\ iPc = "idle"

\* --- multi-step update of "a" to 2 ---
MRead == /\ mPc = "idle"
         /\ mSnap' = tbl /\ mTver' = tver /\ mPc' = "staged"
         /\ UNCHANGED <<tbl, ver, tver, sPc, sV0, sTries, iPc>>
MCommit == /\ mPc = "staged"
           /\ IF "overwrite_no_cas" \in Bugs \/ mTver = tver
              THEN /\ tbl' = [mSnap EXCEPT !["a"] = 2]
                   /\ ver' = [i \in Ids |-> ver[i] + 1]
                   /\ tver' = tver + 1
                   /\ mPc' = "done"
              ELSE /\ mPc' = "conflict" /\ UNCHANGED <<tbl, ver, tver>>
           /\ UNCHANGED <<mSnap, mTver, sPc, sV0, sTries, iPc>>

\* --- single-step update of "b" to 1 (CAS on per-identity version) ---
SVersion == /\ sPc = "v0"
            /\ sV0' = ver["b"] /\ sPc' = "read"
            /\ UNCHANGED <<tbl, ver, tver, mPc, mSnap, mTver, sTries, iPc>>
SRead == /\ sPc = "read"
         /\ IF tbl["b"] = Absent THEN sPc' = "notfound" ELSE sPc' = "write"
         /\ UNCHANGED <<tbl, ver, tver, mPc, mSnap, mTver, sV0, sTries, iPc>>
SWrite == /\ sPc = "write"
          /\ IF ver["b"] = sV0
             THEN /\ tbl' = [tbl EXCEPT !["b"] = 1]
                  /\ ver' = [ver EXCEPT !["b"] = @ + 1]
                  /\ tver' = tver + 1
                  /\ sPc' = "done" /\ UNCHANGED sTries
             ELSE /\ UNCHANGED <<tbl, ver, tver>>
                  /\ IF sTries < MaxRetry THEN (sPc' = "v0" /\ sTries' = sTries + 1)
                                          ELSE (sPc' = "conflict" /\ UNCHANGED sTries)
          /\ UNCHANGED <<mPc, mSnap, mTver, sV0, iPc>>

\* --- single-step insert of "c" = 1 (Append) ---
IInsert == /\ iPc = "idle"
           /\ tbl' = [tbl EXCEPT !["c"] = 1]
           /\ ver' = [ver EXCEPT !["c"] = @ + 1]
           /\ tver' = tver + 1
           /\ iPc' = "done"
           /\ UNCHANGED <<mPc, mSnap, mTver, sPc, sV0, sTries>>

Next == MRead \/ MCommit \/ SVersion \/ SRead \/ SWrite \/ IInsert
Spec == Init /\ [][Next]_vars

TypeOK == /\ mPc \in {"idle", "staged", "done", "conflict"}
          /\ sPc \in {"v0", "read", "write", "done", "conflict", "notfound"}
          /\ iPc \in {"idle", "done"}

\* Safety: an acknowledged single-step write is never silently erased by a concurrent
\* multi-step Overwrite built from a stale full-table image.
NoLostUpdate == /\ (sPc = "done" => tbl["b"] = 1)
                /\ (iPc = "done" => tbl["c"] = 1)
\* Specificity: an acknowledged multi-step update is visible (no false conflict losing it),
\* and an uncontended multi-step update always commits.
MultiApplied == /\ (mPc = "done" => tbl["a"] = 2)
                /\ (mPc = "conflict" => tver # mTver)
=============================================================================
