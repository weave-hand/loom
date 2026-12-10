---- MODULE StandaloneLifecycle ----
\* Lifecycle model of loom standalone composite: run -> serve_composite -> stop_pg.
\* Tasks: E=engine, W=worker, I=ingest, Q=query-api, all in one JoinSet.
EXTENDS Naturals
CONSTANTS Bugs

Tasks == {"E","W","I","Q"}
Done  == {"ok","err","panic"}

VARIABLES phase, task, joined, sd, extSd, outcome, firstErr, pgUp, pgErr

vars == <<phase, task, joined, sd, extSd, outcome, firstErr, pgUp, pgErr>>

Init ==
  /\ phase = "engine_wait"          \* build_pool_managed done, engine spawned
  /\ task = [t \in Tasks |-> IF t = "E" THEN "running" ELSE "none"]
  /\ joined = [t \in Tasks |-> FALSE]
  /\ sd = FALSE
  /\ extSd = FALSE
  /\ outcome = "ok"
  /\ firstErr = "none"
  /\ pgUp = TRUE
  /\ pgErr = FALSE

\* record(): first non-Ok wins (bug "overwrite": last wins)
Rec(t) ==
  IF task[t] \in {"err","panic"}
  THEN /\ outcome' = IF outcome = "ok" \/ "overwrite" \in Bugs THEN t ELSE outcome
       /\ firstErr' = IF firstErr = "none" THEN t ELSE firstErr
  ELSE UNCHANGED <<outcome, firstErr>>

\* Any running task may exit at any time (spontaneous error/panic/clean exit,
\* or reaction to the shutdown fan-out).
TaskExit(t) ==
  /\ task[t] = "running"
  /\ \E r \in Done : task' = [task EXCEPT ![t] = r]
  /\ UNCHANGED <<phase, joined, sd, extSd, outcome, firstErr, pgUp, pgErr>>

\* spawn_engine_awaiting_ready: ready_rx resolves Ok.
EngineReady ==
  /\ phase = "engine_wait" /\ task["E"] = "running"
  /\ phase' = "worker"
  /\ UNCHANGED <<task, joined, sd, extSd, outcome, firstErr, pgUp, pgErr>>

\* ready_tx dropped (engine exited before ready): join_next, return Err.
EngineFailedBeforeReady ==
  /\ phase = "engine_wait" /\ task["E"] \in Done
  /\ joined' = [joined EXCEPT !["E"] = TRUE]
  /\ outcome' = "E"           \* all three branches return Err
  /\ firstErr' = "E"
  /\ phase' = "composite_done"
  /\ UNCHANGED <<task, sd, extSd, pgUp, pgErr>>

\* spawn_worker: build_write_store may fail (?), else spawn worker.
SpawnWorker ==
  /\ phase = "worker"
  /\ \/ /\ task' = [task EXCEPT !["W"] = "running"]
        /\ phase' = "bind"
        /\ UNCHANGED <<outcome, firstErr>>
     \/ \* early `?` return: JoinSet dropped -> remaining tasks aborted
        /\ task' = [t \in Tasks |-> IF task[t] = "running" THEN "aborted" ELSE task[t]]
        /\ outcome' = "startup" /\ firstErr' = "startup"
        /\ phase' = "composite_done"
  /\ UNCHANGED <<joined, sd, extSd, pgUp, pgErr>>

\* Bind both TCP listeners, spawn ingest + qapi, send ready.
BindAndServe ==
  /\ phase = "bind"
  /\ \/ /\ task' = [task EXCEPT !["I"] = "running", !["Q"] = "running"]
        /\ phase' = "serving"
        /\ UNCHANGED <<outcome, firstErr>>
     \/ /\ task' = [t \in Tasks |-> IF task[t] = "running" THEN "aborted" ELSE task[t]]
        /\ outcome' = "startup" /\ firstErr' = "startup"
        /\ phase' = "composite_done"
  /\ UNCHANGED <<joined, sd, extSd, pgUp, pgErr>>

ExternalShutdown ==
  /\ ~extSd
  /\ extSd' = TRUE
  /\ UNCHANGED <<phase, task, joined, sd, outcome, firstErr, pgUp, pgErr>>

NextPhaseAfterSelect == IF "skip_drain" \in Bugs THEN "composite_done" ELSE "draining"

\* tokio::select! { shutdown => {}, Some(j) = join_next() => record }
SelectShutdown ==
  /\ phase = "serving" /\ extSd
  /\ sd' = TRUE
  /\ phase' = NextPhaseAfterSelect
  /\ UNCHANGED <<task, joined, extSd, outcome, firstErr, pgUp, pgErr>>

SelectJoin(t) ==
  /\ phase = "serving" /\ task[t] \in Done /\ ~joined[t]
  /\ joined' = [joined EXCEPT ![t] = TRUE]
  /\ Rec(t)
  /\ sd' = TRUE
  /\ phase' = NextPhaseAfterSelect
  /\ UNCHANGED <<task, extSd, pgUp, pgErr>>

DrainJoin(t) ==
  /\ phase = "draining" /\ task[t] \in Done /\ ~joined[t]
  /\ joined' = [joined EXCEPT ![t] = TRUE]
  /\ Rec(t)
  /\ UNCHANGED <<phase, task, sd, extSd, pgUp, pgErr>>

DrainEmpty ==
  /\ phase = "draining"
  /\ \A t \in Tasks : task[t] = "none" \/ joined[t]
  /\ phase' = "composite_done"
  /\ UNCHANGED <<task, joined, sd, extSd, outcome, firstErr, pgUp, pgErr>>

\* stop_pg: shutdown error surfaced only if outcome was Ok.
StopPg ==
  /\ phase = "composite_done"
  /\ pgUp' = FALSE
  /\ phase' = "stopped"
  /\ \E e \in BOOLEAN :
       /\ pgErr' = e
       /\ outcome' = IF e /\ outcome = "ok" THEN "pg" ELSE outcome
  /\ UNCHANGED <<task, joined, sd, extSd, firstErr>>

Next ==
  \/ \E t \in Tasks : TaskExit(t) \/ SelectJoin(t) \/ DrainJoin(t)
  \/ EngineReady \/ EngineFailedBeforeReady \/ SpawnWorker \/ BindAndServe
  \/ ExternalShutdown \/ SelectShutdown \/ DrainEmpty \/ StopPg

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ task \in [Tasks -> {"none","running","aborted"} \cup Done]
  /\ outcome \in {"ok","pg","startup"} \cup Tasks

\* Safety: PG is stopped only once no serve task is still running (drained, or
\* abort-requested by JoinSet drop on the startup-error path).
PgStopsAfterQuiesce ==
  ~pgUp => \A t \in Tasks : task[t] # "running"

\* Safety: the first recorded error is the one reported.
FirstErrorWins ==
  (phase \in {"composite_done","stopped"} /\ firstErr # "none") => outcome = firstErr

\* Specificity: a clean run (no task error/panic, no startup error, PG stop ok)
\* reports Ok -- clean shutdown does not false-alarm.
CleanRunIsOk ==
  (phase = "stopped" /\ firstErr = "none" /\ ~pgErr) => outcome = "ok"

\* Specificity: if only PG stop failed, it is surfaced.
PgErrSurfacedWhenAlone ==
  (phase = "stopped" /\ firstErr = "none" /\ pgErr) => outcome = "pg"
====
