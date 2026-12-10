---- MODULE ReconcileStranded ----
\* Memory control plane: transform run lifecycle vs queue job lifecycle vs
\* reconcile_stranded_runs (non-atomic: rows snapshot, then transforms sweep).
EXTENDS Naturals, FiniteSets
CONSTANTS Bugs, Workers

VARIABLES job, run, old, wpc, rpc, liveSnap, actualLiveAtSnap, strandedAtSnap, swept, sweptBad, missed
vars == <<job, run, old, wpc, rpc, liveSnap, actualLiveAtSnap, strandedAtSnap, swept, sweptBad, missed>>

Live(j) == j \in {"available", "running"}

Init ==
  \* submit_run: rows+transforms locks held together -> job and Queued run appear atomically
  /\ job = "available" /\ run = "queued" /\ old = FALSE
  /\ wpc = [w \in Workers |-> "idle"]
  /\ rpc = "idle" /\ liveSnap = FALSE /\ actualLiveAtSnap = FALSE /\ strandedAtSnap = FALSE
  /\ swept = FALSE /\ sweptBad = FALSE /\ missed = FALSE

\* queue.dequeue: available, or running with expired lock (reclaim -> zombie)
Dequeue(w) ==
  /\ wpc[w] = "idle" /\ Live(job)
  /\ job' = "running" /\ wpc' = [wpc EXCEPT ![w] = "got"]
  /\ UNCHANGED <<run, old, rpc, liveSnap, actualLiveAtSnap, strandedAtSnap, swept, sweptBad, missed>>

\* mark_run_running: unconditional; started_at = now, which may or may not be <= cutoff
MarkRunning(w) ==
  /\ wpc[w] = "got"
  /\ run' = "running" /\ old' \in BOOLEAN
  /\ wpc' = [wpc EXCEPT ![w] = "marked"]
  /\ UNCHANGED <<job, rpc, liveSnap, actualLiveAtSnap, strandedAtSnap, swept, sweptBad, missed>>

\* finish_run (apply_outcome), unconditional; or the report is lost (RPC failure)
FinishRun(w) ==
  /\ wpc[w] = "marked"
  /\ \E o \in {"ok", "retry", "abandon"}, lost \in BOOLEAN :
       /\ run' = IF lost THEN run
                 ELSE CASE o = "ok" -> "succeeded" [] o = "retry" -> "queued" [] OTHER -> "failed"
       /\ wpc' = [wpc EXCEPT ![w] = o]
  /\ UNCHANGED <<job, old, rpc, liveSnap, actualLiveAtSnap, strandedAtSnap, swept, sweptBad, missed>>

\* queue.complete (row removed) / queue.fail(Retry|Abandon) -- find by id, no state guard
AckJob(w) ==
  /\ wpc[w] \in {"ok", "retry", "abandon"}
  /\ job' = CASE job = "gone" -> "gone"
              [] wpc[w] = "ok" -> "gone"
              [] wpc[w] = "retry" -> "available"
              [] OTHER -> "failed"
  /\ wpc' = [wpc EXCEPT ![w] = "done"]
  /\ UNCHANGED <<run, old, rpc, liveSnap, actualLiveAtSnap, strandedAtSnap, swept, sweptBad, missed>>

Crash(w) ==
  /\ wpc[w] \in {"got", "marked", "ok", "retry", "abandon"}
  /\ wpc' = [wpc EXCEPT ![w] = "dead"]
  /\ UNCHANGED <<job, run, old, rpc, liveSnap, actualLiveAtSnap, strandedAtSnap, swept, sweptBad, missed>>

\* reconcile phase 1: under rows lock, collect run_ids with available|running jobs
ReconcileSnapshot ==
  /\ rpc = "idle" /\ ~swept
  /\ liveSnap' = IF "live_omits_running" \in Bugs THEN job = "available" ELSE Live(job)
  /\ actualLiveAtSnap' = Live(job)
  /\ strandedAtSnap' = (run = "running" /\ old /\ ~Live(job))
  /\ rpc' = "snap"
  /\ UNCHANGED <<job, run, old, wpc, swept, sweptBad, missed>>

\* reconcile phase 2: under transforms lock, sweep Running & old & not in snapshot
ReconcileSweep ==
  /\ rpc = "snap"
  /\ IF run = "running" /\ old /\ ~liveSnap
       THEN /\ run' = "failed" /\ swept' = TRUE
            /\ sweptBad' = (sweptBad \/ actualLiveAtSnap)
            /\ missed' = missed
       ELSE /\ UNCHANGED <<run, swept, sweptBad>>
            /\ missed' = (missed \/ (strandedAtSnap /\ run = "running" /\ old /\ ~Live(job)))
  /\ rpc' = "idle"
  /\ UNCHANGED <<job, old, wpc, liveSnap, actualLiveAtSnap, strandedAtSnap>>

Next ==
  \/ \E w \in Workers : Dequeue(w) \/ MarkRunning(w) \/ FinishRun(w) \/ AckJob(w) \/ Crash(w)
  \/ ReconcileSnapshot \/ ReconcileSweep

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ job \in {"available", "running", "failed", "gone"}
  /\ run \in {"queued", "running", "succeeded", "failed"}
  /\ rpc \in {"idle", "snap"}

\* Safety: never sweep a run whose job was live (available/in-flight) at snapshot time
NoSweepOfLiveRun == ~sweptBad
\* Specificity: a run genuinely stranded (Running, old, job dead) at snapshot and still
\* stranded at sweep time is swept, never skipped
StrandedNotMissed == ~missed
====
