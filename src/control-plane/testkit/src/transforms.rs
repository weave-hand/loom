use control_plane_core::{
    ControlPlane, ControlPlaneError, ObjectType, Ontology, OutputMode, PageReq, RetryPolicy,
    RunOutcome, RunState, RunTrigger, TableControlPlane, TableRef, TransformBody, TransformDef,
    TransformName, TransformRun, Transforms, WatermarkAdvance, mv_key,
};

use crate::tref;

/// Seed a bare `ObjectType` (no properties, no identity) purely so
/// typed-transform validation has a known type name to reference. Mirrors
/// `ontology_contract`'s `ObjectType` seeding shape.
async fn seed_type<O: Ontology>(o: &O, name: &str, schema: &str, table: &str) {
    o.define_type(ObjectType::build(name, (schema, table)).done())
        .await
        .unwrap();
}

/// The `Physical` src→dst Append body shared by `daily_def`'s base shape.
fn phys_body() -> TransformBody {
    TransformBody::Physical {
        inputs: vec![tref("main", "src")],
        output: tref("main", "dst"),
        sql: "select * from src".into(),
        output_mode: OutputMode::Append,
    }
}

/// The base `daily` def: unscheduled, not data-triggered.
fn daily_def() -> TransformDef {
    TransformDef {
        name: TransformName("daily".into()),
        body: phys_body(),
        schedule: None,
        on_input_commit: false,
    }
}

/// `daily`, redefined (upsert) with a different source/output-mode body —
/// certifies that `define_transform` is an upsert.
fn redefined_def() -> TransformDef {
    TransformDef {
        name: TransformName("daily".into()),
        body: TransformBody::Physical {
            inputs: vec![tref("main", "src2")],
            output: tref("main", "dst"),
            sql: "select * from src2".into(),
            output_mode: OutputMode::Overwrite,
        },
        schedule: None,
        on_input_commit: false,
    }
}

/// `nightly`: scheduled on a daily cron, body mirrors `daily_def`'s (pre-upsert).
fn nightly_def() -> TransformDef {
    TransformDef {
        name: TransformName("nightly".into()),
        body: daily_def().body,
        schedule: Some("0 3 * * *".into()),
        on_input_commit: false,
    }
}

/// `typed`: a valid `Typed` body (`Widget` -> `Gadget`), unscheduled.
fn typed_def() -> TransformDef {
    TransformDef {
        name: TransformName("typed".into()),
        body: TransformBody::Typed {
            inputs: vec!["Widget".into()],
            output: "Gadget".into(),
            sql: "select 1".into(),
            output_mode: OutputMode::Append,
        },
        schedule: None,
        on_input_commit: false,
    }
}

/// Contract for the transforms concern. Seeds two ontology types (`Widget`,
/// `Gadget`) for typed-body validation; callers pass a fresh plane.
pub async fn transforms_contract<CP>(cp: &CP)
where
    CP: ControlPlane + Transforms + Ontology + control_plane_core::MvWatermarks,
{
    def_crud_contract(cp).await;
    schedules_contract(cp).await;
    typed_and_cycle_contract(cp).await;
    runs_contract(cp).await;
    run_not_found_contract(cp).await;
    mv_watermark_gc_contract(cp).await;
    shared_output_guard_contract(cp).await;
    rebind_cycle_contract(cp).await;
}

/// define/get/upsert CRUD plus the full `list_transforms` listing — seeds all
/// three transforms (`daily`, `nightly`, `typed`) that the other
/// transforms sub-contracts build on when run through the parent
/// `transforms_contract` on a shared plane.
pub async fn def_crud_contract<CP>(cp: &CP)
where
    CP: ControlPlane + Transforms + Ontology + control_plane_core::MvWatermarks,
{
    // Seed types for typed-body validation (mirror the ObjectType seeding the
    // ontology_contract uses — same table/property shapes).
    seed_type(cp, "Widget", "main", "widget").await;
    seed_type(cp, "Gadget", "main", "gadget").await;

    let def = daily_def();

    // define + get + upsert redefine
    cp.define_transform(def.clone()).await.unwrap();
    assert_eq!(cp.get_transform(&def.name).await.unwrap(), def);
    let redefined = redefined_def();
    cp.define_transform(redefined.clone()).await.unwrap();
    assert_eq!(
        cp.get_transform(&def.name).await.unwrap(),
        redefined,
        "define is an upsert"
    );

    cp.define_transform(nightly_def()).await.unwrap();
    cp.define_transform(typed_def()).await.unwrap();

    // list: name-ordered, full page
    let page = cp.list_transforms(PageReq::default()).await.unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|d| d.name.0.as_str())
            .collect::<Vec<_>>(),
        vec!["daily", "nightly", "typed"]
    );
    assert!(page.next.is_none());
}

/// Cron scheduling lifecycle: invalid cron rejected; valid cron accepted with
/// a derived `next_run_at` in the future; claiming is exactly-once and
/// advances past the probe; unscheduling clears the derived state.
pub async fn schedules_contract<CP>(cp: &CP)
where
    CP: ControlPlane + Transforms + Ontology + control_plane_core::MvWatermarks,
{
    let def = daily_def();
    cp.define_transform(def.clone()).await.unwrap();

    // Schedules (slice 2): invalid cron rejected; valid cron accepted with
    // derived next_run_at in the future; unscheduling clears it.
    // NOTE: capture `before` BEFORE the define — next_cron_occurrence is
    // strictly-after, so nra > define_now >= before can never flake.
    let before = time::OffsetDateTime::now_utc();
    let bad_cron = TransformDef {
        schedule: Some("not a cron".into()),
        ..def.clone()
    };
    assert!(
        matches!(
            cp.define_transform(bad_cron).await,
            Err(ControlPlaneError::Validation(_))
        ),
        "invalid cron rejected"
    );
    let scheduled = nightly_def();
    cp.define_transform(scheduled.clone()).await.unwrap();
    let nra = cp
        .next_run_at(&scheduled.name)
        .await
        .unwrap()
        .expect("scheduled => Some");
    assert!(nra > before, "next_run_at is in the future");
    assert_eq!(
        cp.next_run_at(&def.name).await.unwrap(),
        None,
        "unscheduled => None"
    );
    assert!(matches!(
        cp.next_run_at(&TransformName("nope".into())).await,
        Err(ControlPlaneError::NotFound(_))
    ));

    // Claim: not due yet -> empty; due (probe far in the future) -> claimed
    // exactly once with next_run_at advanced past the probe; immediate
    // re-claim at the same probe -> empty (advance happened atomically).
    let none_due = cp.claim_due_schedules(before, 32).await.unwrap();
    assert!(none_due.is_empty(), "nothing due before next_run_at");
    let probe = before + time::Duration::days(2);
    let claimed = cp.claim_due_schedules(probe, 32).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].name, scheduled.name);
    let advanced = cp
        .next_run_at(&scheduled.name)
        .await
        .unwrap()
        .expect("still scheduled");
    assert!(
        advanced > probe,
        "claim advanced next_run_at past the probe"
    );
    assert!(
        cp.claim_due_schedules(probe, 32).await.unwrap().is_empty(),
        "claim-once"
    );

    // Two claim requests for the same due def: exactly one wins. (For the
    // in-process memory adapter join! serializes — the leg's real
    // concurrency value is against backends with genuine await points, like
    // postgres's SKIP LOCKED transaction.)
    let probe2 = advanced + time::Duration::days(2);
    let (a, b) = tokio::join!(
        cp.claim_due_schedules(probe2, 32),
        cp.claim_due_schedules(probe2, 32)
    );
    let total = a.unwrap().len() + b.unwrap().len();
    assert_eq!(total, 1, "claims for the same due def never both succeed");

    // Unschedule clears the derived state.
    let unscheduled = TransformDef {
        schedule: None,
        ..scheduled.clone()
    };
    cp.define_transform(unscheduled).await.unwrap();
    assert_eq!(cp.next_run_at(&scheduled.name).await.unwrap(), None);
}

/// Typed-body validation (unknown input rejected; valid input accepted) plus
/// data-trigger cycle validation at define time: self-loops, 2-cycles (both
/// physical and typed, the latter resolved through the ontology), and the
/// exact `data_triggered_defs` set.
pub async fn typed_and_cycle_contract<CP>(cp: &CP)
where
    CP: ControlPlane + Transforms + Ontology + control_plane_core::MvWatermarks,
{
    // Seed types for typed-body validation (mirror the ObjectType seeding the
    // ontology_contract uses — same table/property shapes).
    seed_type(cp, "Widget", "main", "widget").await;
    seed_type(cp, "Gadget", "main", "gadget").await;

    let bad_typed = TransformDef {
        name: TransformName("typed".into()),
        body: TransformBody::Typed {
            inputs: vec!["Widget".into(), "Nope".into()],
            output: "Gadget".into(),
            sql: "select 1".into(),
            output_mode: OutputMode::Append,
        },
        schedule: None,
        on_input_commit: false,
    };
    assert!(
        matches!(
            cp.define_transform(bad_typed.clone()).await,
            Err(ControlPlaneError::Validation(_))
        ),
        "unknown typed input rejected"
    );
    let good_typed = TransformDef {
        body: TransformBody::Typed {
            inputs: vec!["Widget".into()],
            output: "Gadget".into(),
            sql: "select 1".into(),
            output_mode: OutputMode::Append,
        },
        ..bad_typed
    };
    cp.define_transform(good_typed.clone()).await.unwrap();

    // -- data triggers: define-time cycle validation (slice 3) --

    let dt_phys = |name: &str, input: (&str, &str), output: (&str, &str)| TransformDef {
        name: TransformName(name.to_string()),
        body: TransformBody::Physical {
            inputs: vec![tref(input.0, input.1)],
            output: tref(output.0, output.1),
            sql: "select 1".to_string(),
            output_mode: OutputMode::Append,
        },
        schedule: None,
        on_input_commit: true,
    };

    // A data-triggered def is accepted and round-trips its flag.
    cp.define_transform(dt_phys("dt-a", ("main", "t1"), ("main", "t2")))
        .await
        .unwrap();
    assert!(
        cp.get_transform(&TransformName("dt-a".into()))
            .await
            .unwrap()
            .on_input_commit
    );

    // A self-loop (reads its own output) is rejected.
    let err = cp
        .define_transform(dt_phys("dt-self", ("main", "s1"), ("main", "s1")))
        .await
        .unwrap_err();
    assert!(matches!(err, ControlPlaneError::Validation(_)), "{err}");

    // Closing a two-cycle against dt-a is rejected...
    let err = cp
        .define_transform(dt_phys("dt-b", ("main", "t2"), ("main", "t1")))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err}");
    // ...and the rejected def was not stored.
    assert!(matches!(
        cp.get_transform(&TransformName("dt-b".into())).await,
        Err(ControlPlaneError::NotFound(_))
    ));

    // Redefining dt-a does not collide with its own previous edges.
    cp.define_transform(dt_phys("dt-a", ("main", "t1"), ("main", "t2")))
        .await
        .unwrap();

    // A typed cycle resolves through the ontology: Widget->(main,widget),
    // Gadget->(main,gadget). dt-t1 reads Widget writes Gadget; dt-t2
    // (reads Gadget writes Widget) closes the loop -> rejected.
    let dt_typed = |name: &str, input: &str, output: &str| TransformDef {
        name: TransformName(name.to_string()),
        body: TransformBody::Typed {
            inputs: vec![input.to_string()],
            output: output.to_string(),
            sql: "select 1".to_string(),
            output_mode: OutputMode::Append,
        },
        schedule: None,
        on_input_commit: true,
    };
    cp.define_transform(dt_typed("dt-t1", "Widget", "Gadget"))
        .await
        .unwrap();
    let err = cp
        .define_transform(dt_typed("dt-t2", "Gadget", "Widget"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err}");

    // data_triggered_defs returns exactly the flagged defs, name-ordered.
    let dt = cp.data_triggered_defs().await.unwrap();
    let names: Vec<&str> = dt.iter().map(|d| d.name.0.as_str()).collect();
    assert_eq!(names, vec!["dt-a", "dt-t1"]);

    // Cleanup so later legs' def counts are unaffected. Redundant when this
    // contract runs alone (its plane dies with it), but `transforms_contract`
    // runs every sub-contract against ONE shared plane, and these two defs
    // would otherwise survive into the later legs.
    cp.delete_transform(&TransformName("dt-a".into()))
        .await
        .unwrap();
    cp.delete_transform(&TransformName("dt-t1".into()))
        .await
        .unwrap();
}

/// Run lifecycle (submit, dequeue, frozen body, running/retry/succeeded) plus
/// `reconcile_stranded_runs` scenarios and `list_runs` filtering — kept as one
/// contract because the count assertions below tally the submit-run baseline
/// together with all four reconcile-scenario runs.
pub async fn runs_contract<CP>(cp: &CP)
where
    CP: ControlPlane + Transforms + Ontology + control_plane_core::MvWatermarks,
{
    seed_type(cp, "Widget", "main", "widget").await;
    seed_type(cp, "Gadget", "main", "gadget").await;

    let def = daily_def();
    cp.define_transform(def.clone()).await.unwrap();
    let redefined = redefined_def();
    cp.define_transform(redefined.clone()).await.unwrap();
    let good_typed = typed_def();

    // submit_run: run recorded Queued + job dequeueable
    let rid = uuid::Uuid::new_v4();
    let run = TransformRun {
        run_id: rid,
        transform: Some(TransformName("daily".into())),
        trigger: RunTrigger::Manual,
        state: RunState::Queued,
        body: redefined.body.clone(),
        queued_at: time::OffsetDateTime::now_utc(),
        started_at: None,
        finished_at: None,
        snapshot_id: None,
        error: None,
    };
    let job = redefined.body.to_job(rid);
    let kinds = vec![job.kind.clone()];
    cp.submit_run(run, job).await.unwrap();
    let got = cp.get_run(rid).await.unwrap();
    assert_eq!(got.state, RunState::Queued);
    assert_eq!(got.transform, Some(TransformName("daily".into())));
    assert_eq!(got.body, redefined.body, "body frozen at submit");
    let j = cp
        .queue()
        .dequeue(&kinds, "w")
        .await
        .unwrap()
        .expect("submitted job");
    assert_eq!(j.payload["run_id"], serde_json::json!(rid.to_string()));

    // Frozen body: redefinition never rewrites run history.
    let mutated = TransformDef {
        body: phys_body(),
        ..redefined.clone()
    };
    cp.define_transform(mutated).await.unwrap();
    assert_eq!(
        cp.get_run(rid).await.unwrap().body,
        redefined.body,
        "run body frozen at submit, unaffected by redefine"
    );

    // lifecycle: running -> retry-queued (error retained) -> running -> succeeded
    cp.mark_run_running(rid).await.unwrap();
    let r = cp.get_run(rid).await.unwrap();
    assert_eq!(r.state, RunState::Running);
    assert!(r.started_at.is_some());
    cp.finish_run(
        rid,
        RunOutcome::RetryQueued {
            error: "flaky".into(),
        },
    )
    .await
    .unwrap();
    let r = cp.get_run(rid).await.unwrap();
    assert_eq!(r.state, RunState::Queued);
    assert_eq!(r.error.as_deref(), Some("flaky"));
    cp.mark_run_running(rid).await.unwrap();
    cp.finish_run(rid, RunOutcome::Succeeded { snapshot_id: 41 })
        .await
        .unwrap();
    let r = cp.get_run(rid).await.unwrap();
    assert_eq!(r.state, RunState::Succeeded);
    assert_eq!(r.snapshot_id, Some(41));
    assert!(r.finished_at.is_some());

    // --- reconcile_stranded_runs: a Running run whose queue job is no longer
    // live (terminal-report lost) is swept to Failed("reporting lost") ---
    let mk_run = |rid: uuid::Uuid| TransformRun {
        run_id: rid,
        transform: Some(TransformName("daily".into())),
        trigger: RunTrigger::Manual,
        state: RunState::Queued,
        body: redefined.body.clone(),
        queued_at: time::OffsetDateTime::now_utc(),
        started_at: None,
        finished_at: None,
        snapshot_id: None,
        error: None,
    };
    let future = || time::OffsetDateTime::now_utc() + time::Duration::hours(1);
    let past = || time::OffsetDateTime::now_utc() - time::Duration::hours(1);

    // (1) Stranded -> Failed: dequeued, marked running, then job abandoned
    // (terminal) with the run never finished.
    let s_rid = uuid::Uuid::new_v4();
    let s_job = redefined.body.to_job(s_rid);
    let s_kinds = vec![s_job.kind.clone()];
    cp.submit_run(mk_run(s_rid), s_job).await.unwrap();
    let s_dq = cp
        .queue()
        .dequeue(&s_kinds, "w")
        .await
        .unwrap()
        .expect("s job");
    cp.mark_run_running(s_rid).await.unwrap();
    cp.queue()
        .fail(s_dq.id, "boom", RetryPolicy::Abandon)
        .await
        .unwrap();
    let swept = cp.reconcile_stranded_runs(future()).await.unwrap();
    assert!(swept.contains(&s_rid), "stranded run is swept: {swept:?}");
    let r = cp.get_run(s_rid).await.unwrap();
    assert_eq!(r.state, RunState::Failed);
    assert_eq!(r.error.as_deref(), Some("reporting lost"));
    assert!(r.finished_at.is_some());

    // (1b) Idempotent: a second sweep does not re-touch the now-Failed run.
    assert!(
        !cp.reconcile_stranded_runs(future())
            .await
            .unwrap()
            .contains(&s_rid),
        "already-Failed run is not re-swept"
    );

    // (2) Live in-flight (job 'running', not failed) is NOT swept.
    let l_rid = uuid::Uuid::new_v4();
    let l_job = redefined.body.to_job(l_rid);
    let l_kinds = vec![l_job.kind.clone()];
    cp.submit_run(mk_run(l_rid), l_job).await.unwrap();
    let _l_dq = cp
        .queue()
        .dequeue(&l_kinds, "w")
        .await
        .unwrap()
        .expect("l job");
    cp.mark_run_running(l_rid).await.unwrap();
    assert!(
        !cp.reconcile_stranded_runs(future())
            .await
            .unwrap()
            .contains(&l_rid),
        "in-flight run is not swept"
    );
    assert_eq!(cp.get_run(l_rid).await.unwrap().state, RunState::Running);

    // (4) Grace guard: a fresh Running run with a failed job is NOT swept when the
    // cutoff predates started_at; a later cutoff catches it.
    let g_rid = uuid::Uuid::new_v4();
    let g_job = redefined.body.to_job(g_rid);
    let g_kinds = vec![g_job.kind.clone()];
    cp.submit_run(mk_run(g_rid), g_job).await.unwrap();
    let g_dq = cp
        .queue()
        .dequeue(&g_kinds, "w")
        .await
        .unwrap()
        .expect("g job");
    cp.mark_run_running(g_rid).await.unwrap();
    cp.queue()
        .fail(g_dq.id, "boom", RetryPolicy::Abandon)
        .await
        .unwrap();
    assert!(
        !cp.reconcile_stranded_runs(past())
            .await
            .unwrap()
            .contains(&g_rid),
        "grace: a fresh run is not swept by an earlier cutoff"
    );
    assert_eq!(cp.get_run(g_rid).await.unwrap().state, RunState::Running);
    assert!(
        cp.reconcile_stranded_runs(future())
            .await
            .unwrap()
            .contains(&g_rid),
        "a later cutoff catches the stranded run"
    );

    // (3) Live available (job still 'available', self-heal case) is NOT swept.
    // MUST run LAST: it deliberately leaves an un-dequeued 'available' job in the
    // shared queue pool. All scenarios build jobs from `redefined.body` (one
    // physical job kind), and dequeue returns the earliest available row — so an
    // available job left dangling before a later scenario's dequeue would be
    // returned in place of that scenario's own job. Keeping (3) last avoids it.
    let a_rid = uuid::Uuid::new_v4();
    let a_job = redefined.body.to_job(a_rid);
    cp.submit_run(mk_run(a_rid), a_job).await.unwrap(); // job stays 'available'
    cp.mark_run_running(a_rid).await.unwrap();
    assert!(
        !cp.reconcile_stranded_runs(future())
            .await
            .unwrap()
            .contains(&a_rid),
        "run with an available job is not swept"
    );

    // a second, ad-hoc failed run; list newest-first + filter
    let rid2 = uuid::Uuid::new_v4();
    let run2 = TransformRun {
        run_id: rid2,
        transform: None,
        trigger: RunTrigger::AdHoc,
        state: RunState::Queued,
        body: good_typed.body.clone(),
        queued_at: time::OffsetDateTime::now_utc(),
        started_at: None,
        finished_at: None,
        snapshot_id: None,
        error: None,
    };
    cp.submit_run(run2, good_typed.body.to_job(rid2))
        .await
        .unwrap();
    cp.finish_run(
        rid2,
        RunOutcome::Failed {
            error: "bad sql".into(),
        },
    )
    .await
    .unwrap();
    let all = cp.list_runs(None, PageReq::default()).await.unwrap();
    assert_eq!(
        all.items.first().map(|r| r.run_id),
        Some(rid2),
        "newest first"
    );
    // rid + the four reconcile-scenario runs (s_rid, l_rid, g_rid, a_rid) + rid2.
    assert_eq!(all.items.len(), 6);
    let named = cp
        .list_runs(Some(&TransformName("daily".into())), PageReq::default())
        .await
        .unwrap();
    let named_ids: std::collections::HashSet<_> = named.items.iter().map(|r| r.run_id).collect();
    assert_eq!(
        named_ids,
        [rid, s_rid, l_rid, g_rid, a_rid].into_iter().collect(),
        "daily filter includes the original run plus the four reconcile-scenario runs"
    );

    // delete: idempotent; runs survive with the frozen name
    cp.delete_transform(&TransformName("daily".into()))
        .await
        .unwrap();
    cp.delete_transform(&TransformName("daily".into()))
        .await
        .unwrap();
    assert!(matches!(
        cp.get_transform(&TransformName("daily".into())).await,
        Err(ControlPlaneError::NotFound(_))
    ));
    let named = cp
        .list_runs(Some(&TransformName("daily".into())), PageReq::default())
        .await
        .unwrap();
    assert_eq!(named.items.len(), 5, "runs survive definition deletion");
}

/// Unknown-run-id probes: `get_run`, `mark_run_running`, and `finish_run` all
/// report `NotFound` for an id that was never submitted.
pub async fn run_not_found_contract<CP>(cp: &CP)
where
    CP: ControlPlane + Transforms + Ontology + control_plane_core::MvWatermarks,
{
    // unknown-id errors
    let nope = uuid::Uuid::new_v4();
    assert!(matches!(
        cp.get_run(nope).await,
        Err(ControlPlaneError::NotFound(_))
    ));
    assert!(matches!(
        cp.mark_run_running(nope).await,
        Err(ControlPlaneError::NotFound(_))
    ));
    assert!(matches!(
        cp.finish_run(nope, RunOutcome::Failed { error: "e".into() })
            .await,
        Err(ControlPlaneError::NotFound(_))
    ));
}

/// road-mv-watermark-aware-gc: deleting or redefining a micro-batch def
/// atomically releases its output's watermark rows — the documented escape
/// hatch out of a GC floor a dead MV would otherwise hold forever — and
/// #627: a CAS whose def is already gone is refused outright rather than
/// resurrecting a defless watermark key.
pub async fn mv_watermark_gc_contract<CP>(cp: &CP)
where
    CP: ControlPlane + Transforms + Ontology + control_plane_core::MvWatermarks,
{
    // --- deleting an MV's registration releases its watermark rows
    // (road-mv-watermark-aware-gc): an MV's watermarks are part of its
    // registration and must go with it, atomically, when the def is deleted —
    // the documented escape hatch out of a GC floor a dead MV would otherwise
    // hold forever (`crate::mv_floor` in the postgres adapter). ---
    let mv_output = tref("main", "mv_del_out");
    let mv_def = TransformDef {
        name: TransformName("mv_del".into()),
        body: TransformBody::MicroBatch {
            source: tref("main", "mv_del_src"),
            output: mv_output.clone(),
            buckets: 1,
            sql: "select id from events".into(),
        },
        schedule: None,
        on_input_commit: false,
    };
    cp.define_transform(mv_def).await.unwrap();
    let mv = mv_key(&mv_output);
    let mv_source_table_id = 9000;
    cp.advance_mv_watermark(
        &mv,
        mv_source_table_id,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 3,
        }],
    )
    .await
    .unwrap();
    assert_eq!(
        cp.mv_watermarks(&mv, mv_source_table_id)
            .await
            .unwrap()
            .get(&0),
        Some(&3),
        "watermark recorded before delete"
    );
    cp.delete_transform(&TransformName("mv_del".into()))
        .await
        .unwrap();
    assert!(
        cp.mv_watermarks(&mv, mv_source_table_id)
            .await
            .unwrap()
            .is_empty(),
        "deleting the MV def releases its watermark rows — no reader, no floor"
    );

    // --- REDEFINING an MV releases the watermark rows of the output it no longer
    // writes. `define_transform` is an upsert; the watermark is keyed by the
    // OUTPUT (`mv_key`), so a redefinition that changes the output — or drops the
    // micro-batch body entirely — would otherwise orphan the OLD key's rows: no
    // def references them, so `delete_transform` (which keys on the def's CURRENT
    // output) can never reach them, while `mv_floor`'s reader set still counts any
    // mv holding watermark rows. That would pin the source's floor forever. Both
    // backends clear the old key inside the define; this certifies it. ---
    let redef_src = tref("main", "mv_redef_src");
    let out_v1 = tref("main", "mv_redef_out_v1");
    let out_v2 = tref("main", "mv_redef_out_v2");
    let mv_redef = |output: &TableRef| TransformDef {
        name: TransformName("mv_redef".into()),
        body: TransformBody::MicroBatch {
            source: redef_src.clone(),
            output: output.clone(),
            buckets: 1,
            sql: "select id from events".into(),
        },
        schedule: None,
        on_input_commit: false,
    };
    let redef_source_table_id = 9001;
    cp.define_transform(mv_redef(&out_v1)).await.unwrap();
    let key_v1 = mv_key(&out_v1);
    cp.advance_mv_watermark(
        &key_v1,
        redef_source_table_id,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 5,
        }],
    )
    .await
    .unwrap();
    assert_eq!(
        cp.mv_watermarks(&key_v1, redef_source_table_id)
            .await
            .unwrap()
            .get(&0),
        Some(&5),
        "watermark recorded before redefine"
    );
    // Redefine with a DIFFERENT output: the old key's rows must go.
    cp.define_transform(mv_redef(&out_v2)).await.unwrap();
    assert!(
        cp.mv_watermarks(&key_v1, redef_source_table_id)
            .await
            .unwrap()
            .is_empty(),
        "redefining an MV's output releases the OLD output key's watermark rows"
    );
    // Redefining with the SAME output is a no-op for the watermark — the MV keeps
    // reading where it left off (that is why the key is the output, not the name).
    let key_v2 = mv_key(&out_v2);
    cp.advance_mv_watermark(
        &key_v2,
        redef_source_table_id,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 7,
        }],
    )
    .await
    .unwrap();
    cp.define_transform(mv_redef(&out_v2)).await.unwrap();
    assert_eq!(
        cp.mv_watermarks(&key_v2, redef_source_table_id)
            .await
            .unwrap()
            .get(&0),
        Some(&7),
        "redefining an MV with the SAME output keeps its watermark — resume, not reset"
    );
    // Flipping the body OFF the micro-batch shape is the same orphaning hazard: the
    // def no longer names any mv key, so the old one must be released too.
    cp.define_transform(TransformDef {
        name: TransformName("mv_redef".into()),
        body: TransformBody::Physical {
            inputs: vec![redef_src.clone()],
            output: tref("main", "mv_redef_phys_out"),
            sql: "select id from mv_redef_src".into(),
            output_mode: OutputMode::Append,
        },
        schedule: None,
        on_input_commit: false,
    })
    .await
    .unwrap();
    assert!(
        cp.mv_watermarks(&key_v2, redef_source_table_id)
            .await
            .unwrap()
            .is_empty(),
        "redefining an MV as a non-MV body releases its watermark rows"
    );
    cp.delete_transform(&TransformName("mv_redef".into()))
        .await
        .unwrap();

    // --- #627: a CAS whose def is gone must be REFUSED (Validation), leaving no ghost row.
    // A run whose watermark CAS commits AFTER its def is deleted would otherwise re-insert a
    // watermark under a now-defless key (the `from == 0` INSERT branch), flooring the source
    // forever and resurrecting the output. Both backends' CAS now guard on a live micro-batch
    // def naming `mv_key(output)`. ---
    let out = TableRef {
        schema: "gc".into(),
        name: "ghost_out".into(),
    };
    let src = TableRef {
        schema: "gc".into(),
        name: "ghost_src".into(),
    };
    let gk = mv_key(&out);
    let tid = 909_i64;
    cp.define_transform(TransformDef {
        name: TransformName("ghost_def".into()),
        body: TransformBody::MicroBatch {
            source: src.clone(),
            output: out.clone(),
            buckets: 4,
            sql: "select * from mv_delta".into(),
        },
        schedule: None,
        on_input_commit: false,
    })
    .await
    .expect("define ghost mv");
    cp.advance_mv_watermark(
        &gk,
        tid,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 3,
        }],
    )
    .await
    .expect("advance while def exists");
    cp.delete_transform(&TransformName("ghost_def".into()))
        .await
        .expect("delete def");
    // delete_transform already removed the watermark rows (certified above); the key is now defless.
    let refused = cp
        .advance_mv_watermark(
            &gk,
            tid,
            &[WatermarkAdvance {
                bucket: 0,
                from: 0,
                to: 6,
            }],
        )
        .await;
    assert!(
        matches!(refused, Err(ControlPlaneError::Validation(_))),
        "post-delete CAS must be Validation, got {refused:?}"
    );
    assert!(
        cp.mv_watermarks(&gk, tid).await.expect("read").is_empty(),
        "no ghost watermark row may exist after a refused post-delete advance"
    );

    // --- #627 mixed-advance: the `from > 0` leg ALREADY rolls back on refusal (the guard is not
    // what makes that safe); here the guard fires first because the def is gone, so assert the
    // WHOLE batch is refused and nothing lands. Re-define, bootstrap bucket 1 to 5, delete, then a
    // mixed [{b0 from0}, {b1 from5}] advance. ---
    cp.define_transform(TransformDef {
        name: TransformName("ghost_def2".into()),
        body: TransformBody::MicroBatch {
            source: src.clone(),
            output: out.clone(),
            buckets: 4,
            sql: "select * from mv_delta".into(),
        },
        schedule: None,
        on_input_commit: false,
    })
    .await
    .expect("re-define");
    cp.advance_mv_watermark(
        &gk,
        tid,
        &[WatermarkAdvance {
            bucket: 1,
            from: 0,
            to: 5,
        }],
    )
    .await
    .expect("seed bucket 1");
    cp.delete_transform(&TransformName("ghost_def2".into()))
        .await
        .expect("delete def2");
    let mixed = cp
        .advance_mv_watermark(
            &gk,
            tid,
            &[
                WatermarkAdvance {
                    bucket: 0,
                    from: 0,
                    to: 3,
                },
                WatermarkAdvance {
                    bucket: 1,
                    from: 5,
                    to: 9,
                },
            ],
        )
        .await;
    assert!(
        matches!(mixed, Err(ControlPlaneError::Validation(_))),
        "mixed advance refused: {mixed:?}"
    );
    assert!(
        cp.mv_watermarks(&gk, tid).await.expect("read").is_empty(),
        "nothing lands after refusal"
    );
}

/// #644 — one output ↔ one micro-batch def. An output table is materialized by AT MOST one
/// micro-batch def; a second, differently-named def over the same output is REFUSED at define
/// time. This invariant is what makes the unqualified `mv_key(output)` watermark deletes in
/// `delete_transform` / `reconcile_mv_watermarks` correct — with it, deleting or redefining one
/// def can never wipe a surviving def's cursor. Certified on both backends as one of
/// `transforms_contract`'s sub-contracts.
pub async fn shared_output_guard_contract<CP>(cp: &CP)
where
    CP: Transforms + control_plane_core::MvWatermarks,
{
    let shared_out = tref("share", "out");
    let mk_mb = |name: &str, source: &TableRef, output: &TableRef| TransformDef {
        name: TransformName(name.into()),
        body: TransformBody::MicroBatch {
            source: source.clone(),
            output: output.clone(),
            buckets: 1,
            sql: "select id from events".into(),
        },
        schedule: None,
        on_input_commit: false,
    };
    cp.define_transform(mk_mb("share_a", &tref("share", "src_a"), &shared_out))
        .await
        .unwrap();
    let shared_key = mv_key(&shared_out);
    let share_tid = 9100_i64;
    cp.advance_mv_watermark(
        &shared_key,
        share_tid,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 4,
        }],
    )
    .await
    .unwrap();

    // Case 1: a DIFFERENTLY-NAMED def claiming the same output is refused; the incumbent's
    // watermark row is untouched (the bug: the old code let it in, then that def's delete /
    // redefine wiped the incumbent's cursor). The error names both defs and the output.
    let refused = cp
        .define_transform(mk_mb("share_b", &tref("share", "src_b"), &shared_out))
        .await;
    match refused {
        Err(ControlPlaneError::Validation(msg)) => {
            assert!(
                msg.contains(&shared_key) && msg.contains("share_a") && msg.contains("share_b"),
                "refusal must name the contested output and both defs, got: {msg}"
            );
        }
        other => panic!("second def over a claimed output must be Validation, got {other:?}"),
    }
    assert_eq!(
        cp.mv_watermarks(&shared_key, share_tid)
            .await
            .unwrap()
            .get(&0),
        Some(&4),
        "the refused define left the incumbent def's watermark untouched"
    );
    assert!(
        matches!(
            cp.get_transform(&TransformName("share_b".into())).await,
            Err(ControlPlaneError::NotFound(_))
        ),
        "the refused def was not persisted"
    );

    // Case 2: same-name redefine keeping the output is the upsert/resume path — accepted.
    cp.define_transform(mk_mb("share_a", &tref("share", "src_a2"), &shared_out))
        .await
        .expect("same-name redefine keeping the output is accepted (resume)");
    assert_eq!(
        cp.mv_watermarks(&shared_key, share_tid)
            .await
            .unwrap()
            .get(&0),
        Some(&4),
        "same-name redefine keeps the incumbent watermark"
    );

    // Case 3: redefining an EXISTING def (currently on its own output) ONTO the claimed output
    // is refused too — the upsert path hits the same guard.
    cp.define_transform(mk_mb(
        "share_c",
        &tref("share", "src_c"),
        &tref("share", "out_c"),
    ))
    .await
    .unwrap();
    assert!(
        matches!(
            cp.define_transform(mk_mb("share_c", &tref("share", "src_c"), &shared_out))
                .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "redefining an existing def onto a claimed output is refused"
    );

    // Case 4: kind-cross — a MicroBatchJoin claiming a MicroBatch's output is refused. The join
    // body is otherwise valid (distinct source/enrich/output, distinct input names, no lookup
    // key), so the refusal is attributable to the one-output guard, not base validation.
    assert!(
        matches!(
            cp.define_transform(TransformDef {
                name: TransformName("share_join".into()),
                body: TransformBody::MicroBatchJoin {
                    source: tref("share", "src_j"),
                    enrich: tref("share", "enrich_j"),
                    on: None,
                    output: shared_out.clone(),
                    buckets: 1,
                    sql: "select id from events".into(),
                },
                schedule: None,
                on_input_commit: false,
            })
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "a MicroBatchJoin claiming a MicroBatch's output is refused (kind-cross)"
    );
}

/// A `define_type` that re-points a binding into a trigger cycle among
/// data-triggered defs is rejected (not silently allowed) — and the rejected
/// rebind leaves the type's binding untouched.
pub async fn rebind_cycle_contract<CP>(cp: &CP)
where
    CP: ControlPlane + Transforms + Ontology + control_plane_core::MvWatermarks,
{
    // --- rebind cycle: a define_type that re-points a binding into a trigger
    // cycle among data-triggered defs is rejected (not silently allowed) ---
    let ta = tref("main", "rc_a");
    let tb = tref("main", "rc_b");
    let tc = tref("main", "rc_c");
    let mk_type = |name: &str, table: &TableRef| {
        ObjectType::build(name, (table.schema.clone(), table.name.clone()))
            .prop_req("id", "Long")
            .identity("id")
            .done()
    };
    cp.define_type(mk_type("RcA", &ta)).await.unwrap();
    cp.define_type(mk_type("RcB", &tb)).await.unwrap();
    cp.define_type(mk_type("RcC", &tc)).await.unwrap();

    let typed_dt = |name: &str, input: &str, output: &str| TransformDef {
        name: TransformName(name.into()),
        body: TransformBody::Typed {
            inputs: vec![input.into()],
            output: output.into(),
            sql: format!("select * from {input}"),
            output_mode: OutputMode::Append,
        },
        schedule: None,
        on_input_commit: true,
    };
    // X: RcA -> RcB, Y: RcB -> RcC — a linear chain, no cycle at define time.
    cp.define_transform(typed_dt("rc-x", "RcA", "RcB"))
        .await
        .expect("define X");
    cp.define_transform(typed_dt("rc-y", "RcB", "RcC"))
        .await
        .expect("define Y");

    // Rebind RcC onto RcA's table: Y now outputs where X reads → X->Y->X cycle.
    // The rebind MUST be rejected.
    let rebind = cp.define_type(mk_type("RcC", &ta)).await;
    assert!(
        matches!(
            rebind,
            Err(control_plane_core::ControlPlaneError::Validation(_))
        ),
        "a rebind that creates a trigger cycle is rejected: {rebind:?}"
    );
    // ... and the rejected rebind left RcC's binding untouched (no partial mutation):
    // a subsequent same-table redefine of RcC (its ORIGINAL table) is a no-op success.
    cp.define_type(mk_type("RcC", &tc))
        .await
        .expect("RcC still bound to its original table");
}

/// A `DataFile` with representative stats, copying the full 7-field literal
/// shape used elsewhere in this file (e.g. `snapshot_replace_contract`).
fn datafile(path: &str, records: i64, bytes: i64) -> control_plane_core::DataFile {
    control_plane_core::DataFile {
        path: path.into(),
        path_is_relative: true,
        file_format: control_plane_core::FileFormat::Parquet,
        record_count: records,
        file_size_bytes: bytes,
        column_stats: vec![],
        parquet_footer_size: Some(10),
    }
}

/// The success mark rides the table-commit transaction: the run flips to
/// Succeeded with the very snapshot the commit allocates, atomically.
pub async fn transform_run_commit_success_contract<CP>(cp: &CP)
where
    CP: ControlPlane + TableControlPlane,
{
    // NOTE the bound: NO `+ Transforms` — postgres's only `TableControlPlane`
    // is `IcebergControlPlane`, which reaches the concern through the
    // `ControlPlane::transforms()` accessor (Task 5), not a direct impl. All
    // concern calls below therefore go `cp.transforms().…`.
    use control_plane_core::{
        ColumnSpec, OutputMode, RunState, RunTrigger, TransformBody, TransformRun,
    };

    let rid = uuid::Uuid::new_v4();
    let body = TransformBody::Physical {
        inputs: vec![tref("main", "src")],
        output: tref("main", "run_dst"),
        sql: "select 1".into(),
        output_mode: OutputMode::Append,
    };
    let run = TransformRun {
        run_id: rid,
        transform: None,
        trigger: RunTrigger::AdHoc,
        state: RunState::Queued,
        body: body.clone(),
        queued_at: time::OffsetDateTime::now_utc(),
        started_at: None,
        finished_at: None,
        snapshot_id: None,
        error: None,
    };
    cp.transforms()
        .submit_run(run, body.to_job(rid))
        .await
        .unwrap();

    let out = tref("main", "run_dst");
    let cols = vec![ColumnSpec {
        name: "id".into(),
        ty: "long".into(),
        nullable: true,
    }];
    let files = vec![datafile("f1.parquet", 1, 10)];

    // Rollback leaves the run untouched.
    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(&out, &cols).await.unwrap();
    tx.append_files(&out, &files).await.unwrap();
    tx.mark_run_succeeded(rid).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(
        cp.transforms().get_run(rid).await.unwrap().state,
        RunState::Queued
    );

    // Commit marks Succeeded at the allocated snapshot.
    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(&out, &cols).await.unwrap();
    tx.append_files(&out, &files).await.unwrap();
    tx.mark_run_succeeded(rid).await.unwrap();
    let snap = tx.commit().await.unwrap().expect("a snapshot");
    let r = cp.transforms().get_run(rid).await.unwrap();
    assert_eq!(r.state, RunState::Succeeded);
    assert_eq!(r.snapshot_id, Some(snap.0));
}

/// Commit one 1-row `DataFile` named `path` into `table` (creating it first
/// if absent) — shared plumbing for each leg of
/// [`transform_data_trigger_contract`].
async fn commit_into<CP: TableControlPlane>(
    cp: &CP,
    table: &TableRef,
    cols: &[control_plane_core::ColumnSpec],
    path: &str,
) {
    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(table, cols).await.unwrap();
    tx.append_files(table, &[datafile(path, 1, 10)])
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

/// Data triggers (slice 3): a table-format commit into a def's input table
/// enqueues a `DataTrigger` run in the same commit; debounce, self-skip via
/// ontology rebinding, and compaction non-firing.
pub async fn transform_data_trigger_contract<CP>(cp: &CP)
where
    CP: ControlPlane + TableControlPlane,
{
    // NOTE the bound: NO `+ Transforms`/`+ Ontology` — postgres's only
    // `TableControlPlane` is `IcebergControlPlane`, which reaches those
    // concerns through the `ControlPlane::transforms()`/`ontology()`
    // accessors (Task 5), not a direct impl. All concern calls below
    // therefore go through `t`/`cp.ontology()`.
    use control_plane_core::{
        ColumnSpec, OutputMode, RunState, RunTrigger, TransformBody, TransformDef, TransformName,
        TransformRun,
    };

    let t = cp.transforms();
    let src = tref("main", "dt_src");
    let dst = tref("main", "dt_dst");
    let cols = vec![ColumnSpec {
        name: "id".into(),
        ty: "long".into(),
        nullable: true,
    }];

    // 1. Physical def fires: commit into src -> one Queued DataTrigger run,
    //    frozen body.
    let def = TransformDef {
        name: TransformName("dt-def".into()),
        body: TransformBody::Physical {
            inputs: vec![src.clone()],
            output: dst.clone(),
            sql: "select * from dt_src".into(),
            output_mode: OutputMode::Append,
        },
        schedule: None,
        on_input_commit: true,
    };
    t.define_transform(def.clone()).await.unwrap();
    commit_into(cp, &src, &cols, "f1").await;
    let runs = t
        .list_runs(Some(&def.name), PageReq::default())
        .await
        .unwrap()
        .items;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].trigger, RunTrigger::DataTrigger);
    assert_eq!(runs[0].state, RunState::Queued);
    assert_eq!(runs[0].body, def.body);

    // 2. Debounce: a second commit does not enqueue a second run.
    commit_into(cp, &src, &cols, "f2").await;
    assert_eq!(
        t.list_runs(Some(&def.name), PageReq::default())
            .await
            .unwrap()
            .items
            .len(),
        1,
        "a queued run debounces a second commit"
    );

    // 3. Running does NOT suppress: mark it running, commit again -> 2 runs.
    t.mark_run_running(runs[0].run_id).await.unwrap();
    commit_into(cp, &src, &cols, "f3").await;
    assert_eq!(
        t.list_runs(Some(&def.name), PageReq::default())
            .await
            .unwrap()
            .items
            .len(),
        2,
        "a running (not queued) run does not debounce"
    );

    // 4. Typed def resolves through the ontology at eval time.
    cp.ontology()
        .define_type(ObjectType::build("Widget", ("main", "dt_widgets")).done())
        .await
        .unwrap();
    cp.ontology()
        .define_type(ObjectType::build("Gadget", ("main", "dt_gadgets")).done())
        .await
        .unwrap();
    let typed = TransformDef {
        name: TransformName("dt-typed".into()),
        body: TransformBody::Typed {
            inputs: vec!["Widget".into()],
            output: "Gadget".into(),
            sql: "select 1".into(),
            output_mode: OutputMode::Append,
        },
        schedule: None,
        on_input_commit: true,
    };
    t.define_transform(typed.clone()).await.unwrap();
    commit_into(cp, &tref("main", "dt_widgets"), &cols, "f4").await;
    assert_eq!(
        t.list_runs(Some(&typed.name), PageReq::default())
            .await
            .unwrap()
            .items
            .len(),
        1,
        "typed def fires via its ontology-resolved input table"
    );

    // 5. Self-skip (defense in depth): rebind Widget so `typed`'s input NOW
    //    resolves to its own output table, then have a run of `typed` commit
    //    into that table with mark_run_succeeded. Without suppression this
    //    would re-trigger `typed`.
    //    FIRST drain leg 4's Queued run (mark_run_running it) — otherwise the
    //    debounce alone would suppress the enqueue and this leg would pass
    //    even with self-skip deleted, testing nothing.
    let leg4_run = t
        .list_runs(Some(&typed.name), PageReq::default())
        .await
        .unwrap()
        .items;
    t.mark_run_running(leg4_run[0].run_id).await.unwrap();
    // Rebind: redefine type Widget -> (main, dt_gadgets), so `typed`'s
    // resolved input now coincides with its own resolved output table.
    cp.ontology()
        .define_type(ObjectType::build("Widget", ("main", "dt_gadgets")).done())
        .await
        .unwrap();
    let rid = uuid::Uuid::new_v4();
    let run = TransformRun {
        run_id: rid,
        transform: Some(typed.name.clone()),
        trigger: RunTrigger::Manual,
        state: RunState::Queued,
        body: typed.body.clone(),
        queued_at: time::OffsetDateTime::now_utc(),
        started_at: None,
        finished_at: None,
        snapshot_id: None,
        error: None,
    };
    t.submit_run(run, typed.body.to_job(rid)).await.unwrap();
    t.mark_run_running(rid).await.unwrap();
    let before = t
        .list_runs(Some(&typed.name), PageReq::default())
        .await
        .unwrap()
        .items
        .len();
    {
        let mut tx = cp.begin_table().await.unwrap();
        tx.create_table(&tref("main", "dt_gadgets"), &cols)
            .await
            .unwrap();
        tx.append_files(&tref("main", "dt_gadgets"), &[datafile("f5", 1, 10)])
            .await
            .unwrap();
        tx.mark_run_succeeded(rid).await.unwrap();
        tx.commit().await.unwrap();
    }
    let after = t
        .list_runs(Some(&typed.name), PageReq::default())
        .await
        .unwrap()
        .items;
    assert_eq!(
        after.len(),
        before,
        "self-commit must not re-trigger the committing transform"
    );
    assert_eq!(t.get_run(rid).await.unwrap().state, RunState::Succeeded);

    // 6. Compaction does not fire: compacting one of src's live files leaves
    //    the run count for `def` unchanged (a compaction stages no
    //    append/replace write, so it can never match a data trigger's
    //    inputs).
    let n = t
        .list_runs(Some(&def.name), PageReq::default())
        .await
        .unwrap()
        .items
        .len();
    {
        let mut tx = cp.begin_table().await.unwrap();
        tx.compact_files(&src, &["f1".to_string()], &[datafile("f6", 3, 30)])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    assert_eq!(
        t.list_runs(Some(&def.name), PageReq::default())
            .await
            .unwrap()
            .items
            .len(),
        n,
        "compaction does not fire data triggers"
    );
}
