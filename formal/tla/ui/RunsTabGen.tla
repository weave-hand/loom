---- MODULE RunsTabGen ----
EXTENDS Naturals, FiniteSets
CONSTANTS Names, MaxGen, Bugs
None == "none"
VARIABLES sel, tab, runs, status, gen, inflight, runInfl
vars == <<sel, tab, runs, status, gen, inflight, runInfl>>

\* Bugs = {"no_bump_on_select"} models the CURRENT code: the transform row-select
\* effect clears tf_runs but does NOT bump tf_runs_gen. Bugs = {} models the fix
\* (row-select effect bumps tf_runs_gen like catalog's fetch_gen.bump()).
SelBump(g) == IF "no_bump_on_select" \in Bugs THEN g ELSE g + 1

Init == /\ sel = None /\ tab = "definition" /\ runs = None /\ status = "idle"
        /\ gen = 0 /\ inflight = {} /\ runInfl = {}

\* on_row -> navigate.push(route.with_selection(n)) : tab reset to default.
\* def effect: clears tf_runs. Runs effect: tab != "runs" -> return (no bump).
SelectRow(n) == /\ gen < MaxGen /\ sel # n
                /\ sel' = n /\ tab' = "definition" /\ runs' = None
                /\ gen' = SelBump(gen)
                /\ UNCHANGED <<status, inflight, runInfl>>

\* on_new -> navigate.replace(route.cleared()): selection None; def effect clears runs.
\* Runs effect: sel None -> return before bump.
Deselect == /\ gen < MaxGen /\ sel # None
            /\ sel' = None /\ tab' = "definition" /\ runs' = None
            /\ gen' = SelBump(gen)
            /\ UNCHANGED <<status, inflight, runInfl>>

\* Back/Forward to a different selection while Runs tab stays active: def effect
\* clears runs; runs effect (already_loaded rides in deps) refires, bumps, fetches.
BackNav(n) == /\ gen + 2 <= MaxGen /\ sel # n /\ tab = "runs"
              /\ LET g1 == SelBump(gen) IN
                 /\ gen' = g1 + 1
                 /\ inflight' = inflight \cup {<<n, g1 + 1>>}
              /\ sel' = n /\ runs' = None /\ status' = "loading"
              /\ UNCHANGED <<tab, runInfl>>

\* on_tab -> with_tab("runs"); runs effect: tab runs, !already_loaded, sel Some -> bump+fetch.
OpenRunsTab == /\ sel # None /\ tab # "runs" /\ gen < MaxGen
               /\ tab' = "runs"
               /\ IF runs = None
                  THEN /\ gen' = gen + 1 /\ inflight' = inflight \cup {<<sel, gen + 1>>}
                       /\ status' = "loading"
                  ELSE UNCHANGED <<gen, inflight, status>>
               /\ UNCHANGED <<sel, runs, runInfl>>

OpenDefTab == /\ sel # None /\ tab = "runs" /\ tab' = "definition"
              /\ UNCHANGED <<sel, runs, status, gen, inflight, runInfl>>

\* list_runs resolves Ok(rows) (non-empty) : gen check.
RunsOk(f) == /\ f \in inflight /\ inflight' = inflight \ {f}
             /\ IF f[2] = gen THEN runs' = f[1] /\ status' = "idle"
                ELSE UNCHANGED <<runs, status>>
             /\ UNCHANGED <<sel, tab, gen, runInfl>>

\* list_runs resolves Err(non-401) : gen check.
RunsErr(f) == /\ f \in inflight /\ inflight' = inflight \ {f}
              /\ IF f[2] = gen THEN status' = "error" ELSE UNCHANGED status
              /\ UNCHANGED <<sel, tab, runs, gen, runInfl>>

\* on_run click (def drawer shown for sel).
StartRun == /\ sel # None /\ sel \notin runInfl /\ runInfl' = runInfl \cup {sel}
            /\ UNCHANGED <<sel, tab, runs, status, gen, inflight>>

\* run_saved_transform success: tf_runs cleared, epoch bumped; open Runs tab only if
\* live selection == name; runs effect refires if tab runs & sel Some.
RunDone(n) == /\ n \in runInfl /\ runInfl' = runInfl \ {n} /\ gen < MaxGen
              /\ LET t2 == IF sel = n THEN "runs" ELSE tab IN
                 /\ tab' = t2 /\ runs' = None
                 /\ IF t2 = "runs" /\ sel # None
                    THEN /\ gen' = gen + 1 /\ inflight' = inflight \cup {<<sel, gen + 1>>}
                         /\ status' = "loading"
                    ELSE UNCHANGED <<gen, inflight, status>>
              /\ UNCHANGED sel

Next == \/ \E n \in Names : SelectRow(n) \/ BackNav(n) \/ RunDone(n)
        \/ Deselect \/ OpenRunsTab \/ OpenDefTab \/ StartRun
        \/ \E f \in inflight : RunsOk(f) \/ RunsErr(f)

Spec == Init /\ [][Next]_vars

TypeOK == /\ sel \in Names \cup {None} /\ runs \in Names \cup {None}
          /\ tab \in {"definition", "runs"} /\ gen \in 0..MaxGen

\* Safety: loaded tf_runs rows always belong to the selected transform.
RunsMatchSelection == runs # None => runs = sel

\* Specificity: on the Runs tab with nothing loaded, a current fetch is in flight
\* or an error is shown (never silently stuck / falsely dropped).
NotStuck == (tab = "runs" /\ sel # None /\ runs = None) =>
              (<<sel, gen>> \in inflight \/ status = "error")
====
