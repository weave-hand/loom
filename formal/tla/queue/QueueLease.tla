---- MODULE QueueLease ----
\* Lease/claim protocol of MemoryControlPlane (src/control-plane/memory/src/queue.rs).
\* One job row, a few workers. Every Queue method holds `rows.lock()` for its whole
\* body, so each method is one atomic action. Time is abstracted to a `fresh`
\* flag: locked_at >= now - lock_timeout. Expire models time passing with no heartbeat.
EXTENDS Naturals, FiniteSets

CONSTANTS Workers, Bugs, MaxAttempts

VARIABLES state,      \* "available" | "running" | "failed" | "gone"
          fresh,      \* locked_at is Some and within lock_timeout
          attempts,
          holder,     \* holder[w] = claim epoch (attempts at claim) or 0 = not holding
          expired,    \* expired[w] = TRUE if w's claim has lapsed since it claimed
          badClaim,   \* history: Dequeue took a row whose current lease was fresh
          freshSteal  \* history: a fresh, unexpired claim was superseded by another claim

vars == <<state, fresh, attempts, holder, expired, badClaim, freshSteal>>

Init == /\ state = "available" /\ fresh = FALSE /\ attempts = 0
        /\ holder = [w \in Workers |-> 0] /\ expired = [w \in Workers |-> FALSE]
        /\ badClaim = FALSE /\ freshSteal = FALSE

\* dequeue: eligible iff available, or running with locked_at None or < cutoff.
Eligible == \/ state = "available"
            \/ (state = "running" /\ (~fresh \/ "reclaim_fresh" \in Bugs))

Dequeue(w) ==
  /\ holder[w] = 0 /\ attempts < MaxAttempts /\ Eligible
  /\ badClaim' = (badClaim \/ (state = "running" /\ fresh))
  /\ freshSteal' = (freshSteal \/ \E v \in Workers : v # w /\ holder[v] # 0 /\ ~expired[v])
  /\ state' = "running" /\ fresh' = TRUE /\ attempts' = attempts + 1
  /\ holder' = [holder EXCEPT ![w] = attempts + 1]
  /\ expired' = [expired EXCEPT ![w] = FALSE]

\* Time passes past lock_timeout without a heartbeat (stalled / slow worker).
Expire ==
  /\ state = "running" /\ fresh
  /\ fresh' = FALSE
  /\ expired' = [v \in Workers |-> IF holder[v] # 0 THEN TRUE ELSE expired[v]]
  /\ UNCHANGED <<state, attempts, holder, badClaim, freshSteal>>

\* heartbeat: find by id only (no state / owner check); sets locked_at = now.
Heartbeat(w) ==
  /\ holder[w] # 0 /\ ~expired[w]
  /\ state # "gone"
  /\ fresh' = TRUE
  /\ UNCHANGED <<state, attempts, holder, expired, badClaim, freshSteal>>

\* complete: retain(r.id != id) -- unconditional delete, no owner check.
Complete(w) ==
  /\ holder[w] # 0
  /\ state' = "gone" /\ fresh' = FALSE
  /\ holder' = [holder EXCEPT ![w] = 0] /\ expired' = [expired EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<attempts, badClaim, freshSteal>>

\* fail(Retry): state=available, locked_at=None if row exists (no owner check).
FailRetry(w) ==
  /\ holder[w] # 0
  /\ IF "owner_check" \in Bugs /\ holder[w] # attempts THEN UNCHANGED <<state, fresh>>
     ELSE IF state # "gone" THEN state' = "available" /\ fresh' = FALSE
     ELSE UNCHANGED <<state, fresh>>
  /\ holder' = [holder EXCEPT ![w] = 0] /\ expired' = [expired EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<attempts, badClaim, freshSteal>>

\* fail(Abandon): state=failed, locked_at=None if row exists.
FailAbandon(w) ==
  /\ holder[w] # 0
  /\ IF state # "gone" THEN state' = "failed" /\ fresh' = FALSE ELSE UNCHANGED <<state, fresh>>
  /\ holder' = [holder EXCEPT ![w] = 0] /\ expired' = [expired EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<attempts, badClaim, freshSteal>>

\* Worker process dies holding the claim: row stays running until lease expires.
Crash(w) ==
  /\ holder[w] # 0
  /\ holder' = [holder EXCEPT ![w] = 0] /\ expired' = [expired EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<state, fresh, attempts, badClaim, freshSteal>>

Next == \/ Expire
        \/ \E w \in Workers : Dequeue(w) \/ Heartbeat(w) \/ Complete(w)
                              \/ FailRetry(w) \/ FailAbandon(w) \/ Crash(w)

Spec == Init /\ [][Next]_vars

TypeOK == /\ state \in {"available", "running", "failed", "gone"}
          /\ fresh \in BOOLEAN /\ attempts \in 0..MaxAttempts

\* Safety: dequeue never hands out a row whose lease is still fresh.
NoFreshReclaim == ~badClaim

\* Specificity: a crashed/stalled worker's row (running, lease expired) is always
\* reclaimable -- the reclaim path does not get stuck.
ExpiredRunningReclaimable == (state = "running" /\ ~fresh) => Eligible

\* Specificity: an abandoned row is never eligible.
FailedNotEligible == state = "failed" => ~Eligible

\* Stronger (aspirational) property: a live, never-expired claim is never superseded.
FreshClaimExclusive == ~freshSteal
====
