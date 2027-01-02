#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::let_underscore_must_use,
    clippy::unused_result_ok,
    clippy::map_err_ignore,
    clippy::unreachable,
    reason = "conformance test-harness library, not a production path"
)]
//! Backend-agnostic contract tests for the control-plane traits.
//! Each adapter runs the same suite against its own implementation.

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use control_plane_core::{
    Acl, Action, ActionDef, ActionKind, ActionName, Auth, Catalog, CompareOp, ControlPlane,
    ControlPlaneError, DatasetRef, Decision, Effect, EventType, GC_JOB_KIND, GcJob, JobSchedule,
    JobTemplate, LINEAGE_MAX_DEPTH, Lineage, LineageEvent, LockoutPolicy, NewJob,
    NewServiceAccount, NewUser, ObjectType, Ontology, Page, PageReq, ParamDef, Policy,
    PolicyTarget, Queue, QueueDepth, Redacted, RetryPolicy, RoleId, RowFilter, RunId, RunRole,
    RunSummary, ScalarValue, SnapshotId, SubjectId, TableControlPlane, TableRef, TypeName, ViewDef,
};
use time::OffsetDateTime;

pub mod acl;
pub mod doubles;
pub mod ontology;
pub mod transforms;

pub use acl::acl_contract;
pub use doubles::{DelegatingControlPlane, FaultAcl, FaultAuth};
pub use ontology::ontology_contract;
pub use transforms::{
    transform_data_trigger_contract, transform_run_commit_success_contract, transforms_contract,
};

fn job(kind: &str) -> NewJob {
    NewJob {
        kind: kind.into(),
        payload: serde_json::json!({}),
        run_at: None,
        priority: 0,
    }
}

/// Wrap a PHC literal for a fixture. `Redacted<String>` deliberately has no
/// `From<&str>`, so this keeps the seeds terse.
fn phc(s: &str) -> Redacted<String> {
    Redacted::new(s.to_owned())
}

/// Define a minimal ontology type (all-`String`, optional properties) so a
/// contract can reference it as a Type target. The table name is the lowercased
/// type name. Used where a type only needs to *exist* (e.g. to satisfy the
/// existence checks on `grant`/`set_policy`/`define_action`).
pub(crate) async fn define_min_type<O: Ontology>(o: &O, name: &str, props: &[&str]) {
    let mut ty = ObjectType::build(name, ("main", name.to_lowercase()));
    for n in props {
        ty = ty.prop(*n, "String");
    }
    o.define_type(ty.done()).await.expect("define type");
}

/// Contract for the `Queue` ops including transactional `enqueue`.
/// `cp` must be freshly empty; `lock_timeout` must match the adapter's configured
/// value so the reclaim assertion is timed correctly.
pub async fn queue_contract<CP: ControlPlane + Queue>(cp: &CP, lock_timeout: Duration) {
    let k = vec!["t".to_string()];
    let w = "worker-1";

    // enqueue -> dequeue (attempts=1) -> complete deletes
    let id = cp.enqueue(job("t")).await.expect("enqueue");
    let j = cp.dequeue(&k, w).await.expect("dequeue").expect("a job");
    assert_eq!(j.id, id);
    assert_eq!(j.attempts, 1);
    cp.complete(id).await.expect("complete");
    assert!(
        cp.dequeue(&k, w).await.unwrap().is_none(),
        "completed job is gone"
    );

    // priority: higher first
    cp.enqueue(NewJob {
        priority: 1,
        ..job("t")
    })
    .await
    .unwrap();
    let hi = cp
        .enqueue(NewJob {
            priority: 5,
            ..job("t")
        })
        .await
        .unwrap();
    assert_eq!(
        cp.dequeue(&k, w).await.unwrap().unwrap().id,
        hi,
        "higher priority first"
    );
    cp.complete(hi).await.unwrap();
    cp.complete(cp.dequeue(&k, w).await.unwrap().unwrap().id)
        .await
        .unwrap();

    // future run_at is not eligible
    let future = OffsetDateTime::now_utc() + Duration::from_secs(3600);
    cp.enqueue(NewJob {
        run_at: Some(future),
        ..job("t")
    })
    .await
    .unwrap();
    assert!(
        cp.dequeue(&k, w).await.unwrap().is_none(),
        "future job not eligible"
    );

    // fail + Retry reschedules; attempts increments
    let r = cp.enqueue(job("t")).await.unwrap();
    assert_eq!(cp.dequeue(&k, w).await.unwrap().unwrap().attempts, 1);
    cp.fail(
        r,
        "boom",
        RetryPolicy::Retry {
            delay: Duration::from_millis(150),
        },
    )
    .await
    .unwrap();
    assert!(
        cp.dequeue(&k, w).await.unwrap().is_none(),
        "retry is delayed"
    );
    tokio::time::sleep(Duration::from_millis(220)).await;
    let again = cp
        .dequeue(&k, w)
        .await
        .unwrap()
        .expect("retry eligible after delay");
    assert_eq!(again.attempts, 2);
    cp.complete(again.id).await.unwrap();

    // fail + Abandon -> terminal
    let a = cp.enqueue(job("t")).await.unwrap();
    cp.dequeue(&k, w).await.unwrap().unwrap();
    cp.fail(a, "dead", RetryPolicy::Abandon).await.unwrap();
    assert!(
        cp.dequeue(&k, w).await.unwrap().is_none(),
        "abandoned never returns"
    );

    // expired-lock reclaim
    let e = cp.enqueue(job("t")).await.unwrap();
    assert_eq!(cp.dequeue(&k, w).await.unwrap().unwrap().id, e);
    assert!(
        cp.dequeue(&k, w).await.unwrap().is_none(),
        "locked, not yet reclaimed"
    );
    tokio::time::sleep(lock_timeout + Duration::from_millis(50)).await;
    let reclaimed = cp
        .dequeue(&k, "worker-2")
        .await
        .unwrap()
        .expect("expired lock reclaimed");
    assert_eq!(reclaimed.id, e);
    assert_eq!(reclaimed.attempts, 2);

    // heartbeat keeps the lock fresh, then complete
    cp.heartbeat(e).await.unwrap();
    cp.complete(e).await.unwrap();

    // transactional enqueue: rolled back -> never dequeued; committed -> dequeued
    let mut tx = cp.begin().await.unwrap();
    tx.enqueue(job("tx")).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(
        cp.dequeue(&["tx".into()], w).await.unwrap().is_none(),
        "rolled-back enqueue is invisible"
    );

    let mut tx = cp.begin().await.unwrap();
    let enqueued = tx.enqueue(job("tx")).await.unwrap();
    let _ = tx.commit().await.unwrap();
    let committed = cp
        .dequeue(&["tx".into()], w)
        .await
        .unwrap()
        .expect("committed enqueue is visible");
    assert_eq!(
        committed.id, enqueued,
        "dequeued job has the id returned by Tx::enqueue"
    );
    cp.complete(committed.id).await.unwrap();

    queue_depth_phase(cp, lock_timeout).await;
}

/// The `Queue::queue_depth` leg of [`queue_contract`], split out as a named
/// phase. MUST run only as that contract's tail: its first assertion is written
/// against the exact row residue the steps above leave behind.
async fn queue_depth_phase<CP: ControlPlane + Queue>(cp: &CP, lock_timeout: Duration) {
    let w = "worker-1";

    // --- queue_depth ---------------------------------------------------
    // Everything above leaves a known residue: ONE `available` job of kind "t"
    // (the future-`run_at` one, which was never completed) and ONE `failed`
    // job of kind "t" (abandoned above). Kind "tx" was enqueued and drained.
    // So depth must report exactly the one pending bucket: terminal `failed`
    // rows are not counted, and a drained kind is *absent* rather than zero.
    assert_eq!(
        cp.queue_depth().await.expect("queue_depth"),
        vec![QueueDepth {
            kind: "t".into(),
            state: "available".into(),
            count: 1,
        }],
        "depth counts pending states only; the abandoned job and the drained \
         kind \"tx\" contribute nothing"
    );

    // A known mix: two kinds, both pending states, ordered by (kind, state).
    cp.enqueue(job("t")).await.unwrap();
    cp.enqueue(job("depth-a")).await.unwrap();
    cp.enqueue(job("depth-a")).await.unwrap();
    let b = cp.enqueue(job("depth-b")).await.unwrap();
    let claimed = cp
        .dequeue(&["depth-a".into()], w)
        .await
        .unwrap()
        .expect("a depth-a job to claim");
    let expected = vec![
        QueueDepth {
            kind: "depth-a".into(),
            state: "available".into(),
            count: 1,
        },
        QueueDepth {
            kind: "depth-a".into(),
            state: "running".into(),
            count: 1,
        },
        QueueDepth {
            kind: "depth-b".into(),
            state: "available".into(),
            count: 1,
        },
        QueueDepth {
            kind: "t".into(),
            state: "available".into(),
            count: 2,
        },
    ];
    assert_eq!(
        cp.queue_depth().await.expect("queue_depth"),
        expected,
        "one row per (kind, state) with the right counts, (kind, state)-ordered"
    );

    // A LAPSED worker lock still reads as `running` — `dequeue` treats such a
    // row as eligible, so the label means "claimed and unfinished", never
    // "actively worked". This is the semantic the trait doc promises.
    tokio::time::sleep(lock_timeout + Duration::from_millis(50)).await;
    assert_eq!(
        cp.queue_depth().await.expect("queue_depth"),
        expected,
        "a job whose lock has expired is still counted under `running`"
    );

    // Draining a kind removes its bucket entirely — it is never reported as a
    // zero. (The gauge consumer is the one obliged to zero-fill.)
    cp.complete(b).await.unwrap();
    let depth = cp.queue_depth().await.expect("queue_depth");
    assert!(
        depth.iter().all(|d| d.kind != "depth-b"),
        "a drained kind is absent from the result, not present with count 0: {depth:?}"
    );
    assert!(
        depth.iter().all(|d| d.count > 0),
        "no bucket is ever reported with a zero count: {depth:?}"
    );

    // Abandoning the claimed job moves it to the terminal `failed` state, so
    // its `running` bucket disappears too.
    cp.fail(claimed.id, "done in", RetryPolicy::Abandon)
        .await
        .unwrap();
    let depth = cp.queue_depth().await.expect("queue_depth");
    assert!(
        depth.iter().all(|d| d.state != "running"),
        "an abandoned job leaves the `running` bucket: {depth:?}"
    );
    assert_eq!(
        depth.iter().find(|d| d.kind == "depth-a").map(|d| d.count),
        Some(1),
        "the sibling `available` depth-a job is untouched: {depth:?}"
    );
}

/// Contract for the job-schedule surface
/// (`Queue::{define,list,delete,fire_due}_job_schedule[s]`). `cp` must be
/// freshly empty (no rows, no schedules) and `Clone + Send + Sync + 'static`
/// for the concurrent-fire leg.
pub async fn job_schedules_contract<CP>(cp: CP)
where
    CP: ControlPlane + Queue + Clone + Send + Sync + 'static,
{
    let gc_payload = serde_json::to_value(GcJob {
        schema: "main".into(),
        name: "events".into(),
    })
    .expect("serialize GcJob payload");

    // --- validation rejections: bad cron / unknown kind / bad payload ---
    assert!(
        matches!(
            cp.define_job_schedule(JobSchedule {
                name: "bad-cron".into(),
                kind: GC_JOB_KIND.into(),
                payload: gc_payload.clone(),
                cron: "not a cron expression".into(),
            })
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "an invalid cron expression is rejected as Validation"
    );
    assert!(
        matches!(
            cp.define_job_schedule(JobSchedule {
                name: "unknown-kind".into(),
                kind: "not_schedulable".into(),
                payload: gc_payload.clone(),
                cron: "0 3 * * *".into(),
            })
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "a non-schedulable kind is rejected as Validation"
    );
    assert!(
        matches!(
            cp.define_job_schedule(JobSchedule {
                name: "bad-payload".into(),
                kind: GC_JOB_KIND.into(),
                payload: serde_json::json!({"nope": true}),
                cron: "0 3 * * *".into(),
            })
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "a payload that fails to decode as the kind's job body is rejected as Validation"
    );

    // --- define + list: next_run_at strictly after the pre-define timestamp ---
    let before = OffsetDateTime::now_utc();
    cp.define_job_schedule(JobSchedule {
        name: "nightly-gc".into(),
        kind: GC_JOB_KIND.into(),
        payload: gc_payload.clone(),
        cron: "0 3 * * *".into(),
    })
    .await
    .expect("define nightly-gc");

    let listed = cp.list_job_schedules().await.expect("list_job_schedules");
    let status = listed
        .iter()
        .find(|s| s.schedule.name == "nightly-gc")
        .expect("nightly-gc is listed");
    assert!(
        status.next_run_at > before,
        "next_run_at is strictly after the pre-define timestamp: {} vs before {before}",
        status.next_run_at
    );

    // --- redefine resets the clock: recomputed from a fresh `now`, not cached ---
    let before_redefine = OffsetDateTime::now_utc();
    cp.define_job_schedule(JobSchedule {
        name: "nightly-gc".into(),
        kind: GC_JOB_KIND.into(),
        payload: gc_payload.clone(),
        cron: "0 3 * * *".into(),
    })
    .await
    .expect("redefine nightly-gc");
    let redefined = cp
        .list_job_schedules()
        .await
        .expect("list after redefine")
        .into_iter()
        .find(|s| s.schedule.name == "nightly-gc")
        .expect("nightly-gc still listed after redefine");
    assert!(
        redefined.next_run_at > before_redefine,
        "redefine resets the clock: next_run_at is strictly after the pre-redefine timestamp"
    );

    // --- not-due fire: `before` predates any due occurrence ---
    assert!(
        cp.fire_due_job_schedules(before, 32)
            .await
            .expect("fire_due_job_schedules (not due)")
            .is_empty(),
        "a schedule not yet due fires nothing"
    );

    // --- due fire: two days out is past the daily cron's next occurrence ---
    let probe = before + time::Duration::days(2);
    let fired = cp
        .fire_due_job_schedules(probe, 32)
        .await
        .expect("fire_due_job_schedules (due)");
    assert_eq!(fired.len(), 1, "exactly one schedule fires at the probe");
    let job_id = fired[0].job.expect("due fire enqueues a job");
    assert_eq!(fired[0].name, "nightly-gc");

    let dequeued = cp
        .dequeue(&[GC_JOB_KIND.to_string()], "w")
        .await
        .expect("dequeue")
        .expect("the fired job is dequeueable");
    assert_eq!(dequeued.id, job_id, "dequeued job matches the fired id");
    assert_eq!(
        dequeued.payload, gc_payload,
        "dequeued job carries the schedule's payload"
    );

    // --- re-fire at the same probe: the earlier advance was atomic ---
    assert!(
        cp.fire_due_job_schedules(probe, 32)
            .await
            .expect("re-fire at same probe")
            .is_empty(),
        "re-firing at the same probe fires nothing (next_run_at already advanced)"
    );

    // --- dedup leg: a fresh due fire leaves an available job, then a second
    // schedule with the same (kind, payload) is suppressed at the same probe ---
    let probe2 = probe + time::Duration::days(1);
    let fired2 = cp
        .fire_due_job_schedules(probe2, 32)
        .await
        .expect("fire nightly-gc again");
    assert_eq!(fired2.len(), 1);
    assert!(
        fired2[0].job.is_some(),
        "nightly-gc fires again at a fresh due probe"
    );
    // Deliberately NOT dequeued: the job stays `available` for the dedup check below.

    cp.define_job_schedule(JobSchedule {
        name: "nightly-gc-dup".into(),
        kind: GC_JOB_KIND.into(),
        payload: gc_payload.clone(),
        cron: "0 3 * * *".into(),
    })
    .await
    .expect("define dup schedule");
    // Advance the dup to the same due probe as nightly-gc's already-advanced state.
    let probe3 = probe2 + time::Duration::days(1);
    let before_dup_fire = cp
        .list_job_schedules()
        .await
        .expect("list before dup fire")
        .into_iter()
        .find(|s| s.schedule.name == "nightly-gc-dup")
        .expect("dup listed")
        .next_run_at;
    let dup_fired = cp
        .fire_due_job_schedules(probe3, 32)
        .await
        .expect("fire at probe3");
    let dup = dup_fired
        .iter()
        .find(|f| f.name == "nightly-gc-dup")
        .expect("dup schedule considered");
    assert!(
        dup.job.is_none(),
        "dup schedule is suppressed: an available job with the same (kind, payload) exists"
    );
    let dup_after = cp
        .list_job_schedules()
        .await
        .expect("list after dup fire")
        .into_iter()
        .find(|s| s.schedule.name == "nightly-gc-dup")
        .expect("dup still listed")
        .next_run_at;
    assert!(
        dup_after > before_dup_fire,
        "the dup's next_run_at advances even though its firing was suppressed"
    );

    // Drain any available gc_table job left over from the dedup leg (never
    // dequeued above, by design) so the concurrent leg starts from an empty
    // queue — otherwise a stale available row would suppress every fire below.
    while let Some(j) = cp
        .dequeue(&[GC_JOB_KIND.to_string()], "cleanup")
        .await
        .expect("drain dequeue")
    {
        cp.complete(j.id).await.expect("drain complete");
    }

    // --- concurrent leg: two concurrent callers firing the SAME due schedule
    // fire it exactly once — the per-schedule exactly-once guarantee. On postgres
    // `SELECT … FOR UPDATE SKIP LOCKED` hands the due row to exactly one caller;
    // on memory the whole call is serialized under the `schedules` lock, so the
    // loser sees the already-advanced `next_run_at` and fires nothing.
    //
    // We delete the dup first so `nightly-gc` is the ONLY due schedule. That is
    // deliberate: the cross-schedule dedup (two *distinct* rows sharing a
    // `(kind, payload)`) is best-effort and is exercised deterministically by the
    // non-concurrent dedup leg above — it does NOT hold under two concurrent
    // callers, because `pg_insert_if_absent`'s READ COMMITTED `WHERE NOT EXISTS`
    // cannot see the other transaction's uncommitted insert. Asserting on it here
    // would be a postgres-only flake. The per-schedule guarantee below is the one
    // the design actually makes, and it is deterministic on both adapters.
    cp.delete_job_schedule("nightly-gc-dup")
        .await
        .expect("delete dup before the concurrent leg");
    let probe4 = probe3 + time::Duration::days(3);
    let cp_a = cp.clone();
    let cp_b = cp.clone();
    let (fired_a, fired_b) = tokio::join!(
        async move { cp_a.fire_due_job_schedules(probe4, 32).await },
        async move { cp_b.fire_due_job_schedules(probe4, 32).await },
    );
    let fired: Vec<_> = fired_a
        .expect("concurrent fire a")
        .into_iter()
        .chain(fired_b.expect("concurrent fire b"))
        .filter(|f| f.job.is_some())
        .collect();
    assert_eq!(
        fired.len(),
        1,
        "two concurrent callers fire the same due schedule exactly once"
    );
    assert_eq!(fired[0].name, "nightly-gc");

    // --- delete: gone from list; deleting again is NotFound ---
    cp.delete_job_schedule("nightly-gc")
        .await
        .expect("delete nightly-gc");
    assert!(
        !cp.list_job_schedules()
            .await
            .expect("list after delete")
            .iter()
            .any(|s| s.schedule.name == "nightly-gc"),
        "deleted schedule no longer listed"
    );
    assert!(
        matches!(
            cp.delete_job_schedule("nightly-gc").await,
            Err(ControlPlaneError::NotFound(_))
        ),
        "deleting an already-deleted schedule is NotFound"
    );
}

/// Contract for `Queue::await_jobs`. Takes `cp` by value (must be `Clone + Send +
/// Sync + 'static`) so the test can hold one handle in a spawned waiter and use
/// another to enqueue. Both adapters satisfy these bounds.
pub async fn await_jobs_contract<CP>(cp: CP)
where
    CP: ControlPlane + Queue + Clone + Send + Sync + 'static,
{
    let k = vec!["w".to_string()];

    // (a) idle: returns cleanly at/after the timeout (no job ever arrives).
    let t0 = std::time::Instant::now();
    cp.await_jobs(&k, Duration::from_millis(150))
        .await
        .expect("await_jobs returns Ok on timeout");
    let idle = t0.elapsed();
    assert!(
        idle >= Duration::from_millis(120) && idle < Duration::from_secs(2),
        "idle await_jobs should block ~the timeout, blocked {idle:?}"
    );

    // (b) wakeup: a concurrent enqueue releases a waiter well before its long timeout.
    let cp2 = cp.clone();
    let kk = k.clone();
    let waiter = tokio::spawn(async move { cp2.await_jobs(&kk, Duration::from_secs(30)).await });
    tokio::time::sleep(Duration::from_millis(100)).await; // let the waiter register / LISTEN
    let t1 = std::time::Instant::now();
    cp.enqueue(NewJob {
        kind: "w".into(),
        payload: serde_json::json!({}),
        run_at: None,
        priority: 0,
    })
    .await
    .expect("enqueue");
    waiter.await.expect("waiter task").expect("await_jobs ok");
    assert!(
        t1.elapsed() < Duration::from_secs(5),
        "enqueue wakeup should beat the 30s timeout, took {:?}",
        t1.elapsed()
    );
}

/// A column to create in a seeded table.
pub struct SeedColumn {
    pub name: String,
    pub ty: String,
    pub nullable: bool,
}

/// A request to arrange catalog state: create `table` with `columns`, then apply
/// each entry of `row_batches` as its own snapshot adding one data file of that
/// many rows.
pub struct SeedSpec {
    pub table: TableRef,
    pub columns: Vec<SeedColumn>,
    pub row_batches: Vec<usize>,
}

/// A snapshot produced by seeding one batch.
#[derive(Clone, Copy, Debug)]
pub struct SeededSnapshot {
    pub snapshot: SnapshotId,
    pub files_added: usize,
}

/// Test-only seam for arranging catalog state. Each backend implements it
/// differently (the fake builds its state directly; the pg adapter drives its
/// Iceberg catalog). Never referenced by production code.
#[async_trait]
pub trait CatalogSeed {
    /// Create the table if absent and apply each row-batch as its own snapshot.
    /// Returns the per-batch snapshots, in order.
    async fn seed(&self, spec: SeedSpec) -> Vec<SeededSnapshot>;

    /// Drop `table`. Returns the snapshot `D` at which it was dropped: the table and
    /// its files/columns gain `D` as their `end_snapshot`, so the table is not live at
    /// `D` or later, but remains live (time-travellable) at any snapshot `< D`.
    async fn drop_table(&self, table: &TableRef) -> SnapshotId;
}

/// Contract for the `Catalog` read surface. `catalog` and `seeder` may be the
/// same backend behind two handles. Assertions key off the snapshot ids the
/// seeder reports, so this suite is backend-agnostic and fidelity-safe.
pub async fn catalog_contract<C, S>(catalog: &C, seeder: &S)
where
    C: Catalog,
    S: CatalogSeed,
{
    let t = TableRef {
        schema: "main".into(),
        name: "events".into(),
    };
    let seeded = seeder
        .seed(SeedSpec {
            table: t.clone(),
            columns: vec![
                SeedColumn {
                    name: "id".into(),
                    ty: "long".into(),
                    nullable: false,
                },
                SeedColumn {
                    name: "name".into(),
                    ty: "string".into(),
                    nullable: true,
                },
            ],
            row_batches: vec![10, 20],
        })
        .await;
    assert_eq!(seeded.len(), 2, "two batches => two snapshots");
    // current_snapshot is the last batch's snapshot.
    let cur = catalog
        .current_snapshot(&t)
        .await
        .expect("current_snapshot");
    assert_eq!(
        cur.id, seeded[1].snapshot,
        "current is the latest seeded snapshot"
    );

    // files: one live at the first batch, two by the second (begin_snapshot range).
    assert_eq!(
        catalog
            .files(&t, seeded[0].snapshot, PageReq::unbounded())
            .await
            .unwrap()
            .len(),
        1,
        "one file live at the first batch"
    );
    assert_eq!(
        catalog
            .files(&t, seeded[1].snapshot, PageReq::unbounded())
            .await
            .unwrap()
            .len(),
        2,
        "two files live by the second batch"
    );
    // row_count: SUM(record_count) over files live at a snapshot. row_batches
    // vec![10, 20] => 10 rows at the first snapshot, 30 by the second.
    assert_eq!(
        catalog.row_count(&t, seeded[0].snapshot).await.unwrap(),
        10,
        "10 rows live at the first batch"
    );
    assert_eq!(
        catalog.row_count(&t, seeded[1].snapshot).await.unwrap(),
        30,
        "30 rows live by the second batch"
    );
    // A never-existed table => NotFound, mirroring files()' not-live gate.
    // NOTE: do NOT use `SnapshotId(seeded[0].snapshot.0 - 1)` — the memory seeder
    // allocates a table-creation snapshot BEFORE the first batch, so that id is a
    // LIVE (creation) snapshot and row_count returns Ok(0), not NotFound. Asserting
    // on a table that was never seeded sidesteps the trap and holds on both adapters.
    let never = TableRef {
        schema: "main".into(),
        name: "does_not_exist".into(),
    };
    assert!(
        matches!(
            catalog.row_count(&never, seeded[1].snapshot).await,
            Err(ControlPlaneError::NotFound(_))
        ),
        "row_count on a never-existed table is NotFound"
    );
    // snapshots: ascending history, includes both batch snapshots, ends at current.
    let hist = catalog
        .snapshots(&t, PageReq::unbounded())
        .await
        .unwrap()
        .items;
    assert!(
        hist.windows(2).all(|w| w[0].id < w[1].id),
        "snapshots are ascending"
    );
    assert!(
        hist.iter().any(|s| s.id == seeded[0].snapshot),
        "history includes the first batch snapshot"
    );
    assert_eq!(
        hist.last().unwrap().id,
        cur.id,
        "history ends at the current snapshot"
    );
    // snapshot_as_of: exact latest time -> latest; a time strictly between the two
    // seeded snapshots -> the earlier; strictly before the first -> None.
    let s0 = hist.iter().find(|s| s.id == seeded[0].snapshot).unwrap();
    let s1 = hist.iter().find(|s| s.id == seeded[1].snapshot).unwrap();
    assert_eq!(
        catalog
            .snapshot_as_of(&t, s1.time)
            .await
            .unwrap()
            .map(|s| s.id),
        Some(s1.id),
        "as_of at the latest snapshot's time resolves to it"
    );
    // Guard the midpoint assertion: only meaningful when the two snapshots have
    // distinct times (a very fast backend may stamp both within clock resolution).
    if s0.time < s1.time {
        let between = s0.time + (s1.time - s0.time) / 2;
        assert_eq!(
            catalog
                .snapshot_as_of(&t, between)
                .await
                .unwrap()
                .map(|s| s.id),
            Some(s0.id),
            "as_of between the two resolves to the earlier"
        );
    }
    assert_eq!(
        catalog
            .snapshot_as_of(&t, s0.time - time::Duration::seconds(1))
            .await
            .unwrap(),
        None,
        "as_of before the first snapshot resolves to None"
    );

    // snapshot(id): exact history lookup — a seeded id resolves with its time;
    // an id above the newest global snapshot is None (NOT live-forward like the
    // liveness range); an id below the table's first LIVE snapshot is None.
    // Keyed off `hist.first()`, not `s0` (`seeded[0].snapshot`, the first batch):
    // the memory seeder allocates a table-creation snapshot before the first
    // batch, so the table's true first live snapshot can precede `s0` — see
    // `MemSeeder`/`seed_catalog`. `hist` already carries every live snapshot for
    // `t`, so `hist.first()` is that true first-live point on both backends.
    let got = catalog.snapshot(&t, s0.id).await.unwrap();
    assert_eq!(
        got.as_ref().map(|s| s.id),
        Some(s0.id),
        "seeded id resolves"
    );
    assert_eq!(
        got.map(|s| s.time),
        Some(s0.time),
        "resolved snapshot carries its time"
    );
    assert_eq!(
        catalog
            .snapshot(&t, SnapshotId(cur.id.0 + 1_000_000))
            .await
            .unwrap(),
        None,
        "an id above the newest snapshot does not resolve"
    );
    let first_live = hist.first().unwrap().id;
    assert_eq!(
        catalog
            .snapshot(&t, SnapshotId(first_live.0 - 1))
            .await
            .unwrap(),
        None,
        "an id before the table's first live snapshot does not resolve"
    );

    // snapshot_horizon(cutoff): strictly-before max; None when nothing has aged out.
    // Cutoff is `hist.first()`'s time (not `s0.time`) for the same bootstrap-snapshot
    // reason above: `hist.first()` is the earliest snapshot the freshly-seeded backend
    // ever allocated (both harnesses are freshly seeded: `MemSeeder` on a new
    // `MemoryControlPlane`, the pg harness on a `fresh_db` — a brand-new database with
    // no pre-existing snapshot rows), so nothing can be strictly before it.
    assert_eq!(
        catalog
            .snapshot_horizon(hist.first().unwrap().time)
            .await
            .unwrap(),
        None,
        "cutoff at the first snapshot's time: nothing strictly before -> None"
    );
    assert_eq!(
        catalog
            .snapshot_horizon(cur.time + time::Duration::seconds(1))
            .await
            .unwrap(),
        Some(cur.id),
        "cutoff after the newest snapshot -> the newest id"
    );
    if s0.time < s1.time {
        assert_eq!(
            catalog.snapshot_horizon(s1.time).await.unwrap(),
            Some(s0.id),
            "cutoff at s1's time -> s0 (strictly-before semantics)"
        );
    }

    // schema at current: the two columns, in order, with loom logical types and
    // correct nullability. The contract seeds loom LOGICAL types (`long`/`string`);
    // `Catalog::schema()` returns logical types for every backend (the pg adapter
    // round-trips them through its physical catalog), so we pin the exact values.
    let sch = catalog.schema(&t, cur.id).await.unwrap();
    assert_eq!(
        sch.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "name"],
        "columns in order"
    );
    assert_eq!(
        sch.columns[0].ty, "long",
        "seeded `long` reads back as loom logical `long`"
    );
    assert_eq!(
        sch.columns[1].ty, "string",
        "seeded `string` reads back as loom logical `string`"
    );
    assert!(
        sch.columns[1].nullable && !sch.columns[0].nullable,
        "nullability preserved"
    );

    // a table that never existed -> NotFound (variant, not message).
    let missing = TableRef {
        schema: "main".into(),
        name: "nope".into(),
    };
    assert!(
        matches!(
            catalog.current_snapshot(&missing).await,
            Err(control_plane_core::ControlPlaneError::NotFound(_))
        ),
        "missing table current_snapshot is NotFound"
    );
    assert!(
        matches!(
            catalog.snapshots(&missing, PageReq::unbounded()).await,
            Err(control_plane_core::ControlPlaneError::NotFound(_))
        ),
        "missing table snapshots is NotFound"
    );

    // list_tables: a single full `(schema, name)`-ordered page of the live tables,
    // including the seeded one.
    let listed = catalog
        .list_tables(PageReq::unbounded())
        .await
        .expect("list_tables");
    assert!(listed.next.is_none(), "single full page");
    let mut sorted = listed.items.clone();
    sorted.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
    assert_eq!(listed.items, sorted, "(schema, name)-ordered");
    assert!(listed.items.contains(&t), "seeded table listed");
    catalog_contract_snapshot_intact(catalog, seeder, &t, s0.id, s1.id).await;
}

/// `snapshot_intact(at, horizon)` assertions for `catalog_contract`, factored out because
/// this block ends by dropping the table — it must stay the LAST thing `catalog_contract`
/// does, since every other assertion above depends on the table still being live. `s0`/`s1`
/// are the two seeded batches' snapshot ids, already resolved by the caller.
async fn catalog_contract_snapshot_intact<C, S>(
    catalog: &C,
    seeder: &S,
    t: &TableRef,
    s0: SnapshotId,
    s1: SnapshotId,
) where
    C: Catalog,
    S: CatalogSeed,
{
    // `s0` and `s1` are the two seeded batches; seeding APPENDS, so nothing is end-capped
    // and every read is complete — this is exactly the case the old `at < H` proxy got
    // wrong.
    assert!(
        catalog.snapshot_intact(t, s0, s1).await.unwrap(),
        "append-only: no row visible at s0 is end-capped at all, so s0 is intact even \
         though s0 < horizon (this is the whole point of the fix)"
    );
    assert!(
        catalog.snapshot_intact(t, s1, s1).await.unwrap(),
        "at == horizon is trivially intact"
    );

    // Now end-cap: dropping the table end-caps every file at D. A read at s0 is then
    // exposed the moment D falls at or below the horizon.
    let d = seeder.drop_table(t).await;
    assert!(
        !catalog.snapshot_intact(t, s0, d).await.unwrap(),
        "the drop end-capped s0's files at D; with horizon == D they are reclaim-eligible, \
         so s0 is NOT intact"
    );
    assert!(
        catalog.snapshot_intact(t, s0, s1).await.unwrap(),
        "same end-cap, but horizon == s1 < D: the files are end-capped ABOVE the horizon, \
         so nothing may be reclaimed and s0 is still intact"
    );
}

/// Contract for the MVCC `end`-bound and before-existence branches of the catalog
/// read surface — the half the append-only `catalog_contract` never reaches. A table
/// dropped at snapshot `D` is not live at `D` or later (`end > s` false) but remains
/// time-travellable at any snapshot `< D` (`end > s` true with a non-null `end`); and a
/// table is not live before its `begin` (`begin <= s` false). `current_snapshot`/
/// `snapshots` stay drop-aware (latest *live* snapshot), distinct from a never-existed
/// table's `NotFound`.
pub async fn catalog_delete_contract<C, S>(catalog: &C, seeder: &S)
where
    C: Catalog,
    S: CatalogSeed,
{
    use control_plane_core::ControlPlaneError::NotFound;

    // Pre-seed an unrelated table FIRST so the global snapshot counter advances; its
    // snapshot predates the target table's existence.
    let other = TableRef {
        schema: "main".into(),
        name: "other".into(),
    };
    let pre = seeder
        .seed(SeedSpec {
            table: other.clone(),
            columns: vec![SeedColumn {
                name: "id".into(),
                ty: "long".into(),
                nullable: false,
            }],
            row_batches: vec![1],
        })
        .await;
    let before = pre[0].snapshot;

    // Seed the target table with two batches.
    let t = TableRef {
        schema: "main".into(),
        name: "events".into(),
    };
    let seeded = seeder
        .seed(SeedSpec {
            table: t.clone(),
            columns: vec![
                SeedColumn {
                    name: "id".into(),
                    ty: "long".into(),
                    nullable: false,
                },
                SeedColumn {
                    name: "name".into(),
                    ty: "string".into(),
                    nullable: true,
                },
            ],
            row_batches: vec![10, 20],
        })
        .await;
    assert_eq!(seeded.len(), 2);
    let s1 = seeded[1].snapshot;

    // Live before the drop.
    assert_eq!(catalog.current_snapshot(&t).await.unwrap().id, s1);
    assert_eq!(
        catalog
            .files(&t, s1, PageReq::unbounded())
            .await
            .unwrap()
            .len(),
        2
    );

    // before-existence: not live at a snapshot before its begin (`begin <= s` false).
    assert!(
        matches!(
            catalog.files(&t, before, PageReq::unbounded()).await,
            Err(NotFound(_))
        ),
        "not live before it existed (files)"
    );
    assert!(
        matches!(catalog.schema(&t, before).await, Err(NotFound(_))),
        "not live before it existed (schema)"
    );

    // Drop it.
    // With BOTH tables live, list_tables pins the (schema, name) ordering on a
    // genuinely multi-element list (the post-drop assert below sees only one).
    let both = catalog
        .list_tables(PageReq::unbounded())
        .await
        .expect("list_tables before drop")
        .items;
    assert_eq!(
        both,
        vec![t.clone(), other.clone()],
        "both live tables listed, (schema, name)-ordered"
    );

    let d = seeder.drop_table(&t).await;
    assert!(d > s1, "drop creates a later snapshot");

    // `end > s` false: not live AT the drop snapshot.
    assert!(
        matches!(
            catalog.files(&t, d, PageReq::unbounded()).await,
            Err(NotFound(_))
        ),
        "not live at the drop snapshot (files)"
    );
    assert!(
        matches!(catalog.schema(&t, d).await, Err(NotFound(_))),
        "not live at the drop snapshot (schema)"
    );

    // snapshot(id): the table is not live at its own drop snapshot, but history
    // before the drop (a seeded batch snapshot) stays resolvable.
    assert_eq!(
        catalog.snapshot(&t, d).await.unwrap(),
        None,
        "not live at the drop snapshot (snapshot)"
    );
    assert_eq!(
        catalog
            .snapshot(&t, seeded[0].snapshot)
            .await
            .unwrap()
            .map(|s| s.id),
        Some(seeded[0].snapshot),
        "history before the drop stays resolvable"
    );

    // `end > s` true (non-null end): time-travel into the live past still works.
    assert_eq!(
        catalog
            .files(&t, s1, PageReq::unbounded())
            .await
            .unwrap()
            .len(),
        2,
        "time-travel before the drop still sees files"
    );
    assert_eq!(
        catalog.schema(&t, s1).await.unwrap().columns.len(),
        2,
        "time-travel before the drop still sees the schema"
    );

    // History excludes the drop snapshot; current is still the last LIVE snapshot.
    let hist = catalog
        .snapshots(&t, PageReq::unbounded())
        .await
        .unwrap()
        .items;
    assert!(
        hist.iter().all(|sn| sn.id < d),
        "history excludes the drop snapshot"
    );
    assert_eq!(
        catalog.current_snapshot(&t).await.unwrap().id,
        s1,
        "current is the last live snapshot (drop-aware)"
    );

    // A never-existed table is still NotFound (distinct from dropped).
    let nope = TableRef {
        schema: "main".into(),
        name: "nope".into(),
    };
    assert!(
        matches!(catalog.current_snapshot(&nope).await, Err(NotFound(_))),
        "never-existed table is NotFound"
    );

    // list_tables sees the drop: the end-capped table is no longer live, while the
    // untouched `other` table still is.
    let listed = catalog
        .list_tables(PageReq::unbounded())
        .await
        .expect("list_tables after drop")
        .items;
    assert!(!listed.contains(&t), "dropped table no longer listed");
    assert!(listed.contains(&other), "unrelated table still listed");
}

/// Contract for the catalog view surface: define/get/list/drop, base
/// delegation of the snapshot+schema reads, and every write-time rejection.
pub async fn catalog_view_contract<C, S>(catalog: &C, seeder: &S)
where
    C: Catalog + Sync,
    S: CatalogSeed,
{
    let base = TableRef {
        schema: "main".into(),
        name: "customers".into(),
    };
    let seeded = seeder
        .seed(SeedSpec {
            table: base.clone(),
            columns: vec![
                SeedColumn {
                    name: "id".into(),
                    ty: "long".into(),
                    nullable: false,
                },
                SeedColumn {
                    name: "region".into(),
                    ty: "string".into(),
                    nullable: true,
                },
                SeedColumn {
                    name: "amount".into(),
                    ty: "long".into(),
                    nullable: true,
                },
            ],
            row_batches: vec![10],
        })
        .await;
    let base_snap = seeded[0].snapshot;

    let view = TableRef {
        schema: "gov".into(),
        name: "customers_eu".into(),
    };
    let vdef = ViewDef {
        view: view.clone(),
        base: base.clone(),
        predicate: Some(RowFilter::Compare {
            property: "region".into(),
            op: CompareOp::Eq,
            value: ScalarValue::Text("EU".into()),
        }),
        columns: Some(vec!["id".into(), "region".into()]),
    };
    catalog
        .define_view(vdef.clone())
        .await
        .expect("define_view");

    // get_view round-trips; a physical ref is not a view.
    assert_eq!(catalog.get_view(&view).await.unwrap(), Some(vdef.clone()));
    assert_eq!(catalog.get_view(&base).await.unwrap(), None);

    // list_views: (schema, name)-ordered single page containing the view.
    let listed = catalog.list_views(PageReq::unbounded()).await.unwrap();
    assert!(listed.next.is_none(), "single full page");
    assert!(listed.items.contains(&vdef), "defined view listed");

    // list_tables stays physical-only.
    let tables = catalog.list_tables(PageReq::unbounded()).await.unwrap();
    assert!(
        !tables.items.contains(&view),
        "views are not physical tables"
    );

    // Read delegation: snapshot reads resolve through the base...
    assert_eq!(
        catalog.current_snapshot(&view).await.unwrap().id,
        catalog.current_snapshot(&base).await.unwrap().id,
        "current_snapshot(view) delegates to base"
    );
    // ...and schema narrows to the projection, keeping base column order/types.
    let vschema = catalog.schema(&view, base_snap).await.unwrap();
    assert_eq!(
        vschema
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "region"],
        "schema(view) is the projected base schema"
    );
    assert_eq!(vschema.columns[0].ty, "long");

    // A projection-less view reads the full base schema.
    let full = TableRef {
        schema: "gov".into(),
        name: "customers_all".into(),
    };
    catalog
        .define_view(ViewDef {
            view: full.clone(),
            base: base.clone(),
            predicate: None,
            columns: None,
        })
        .await
        .expect("define projection-less view");
    assert_eq!(
        catalog.schema(&full, base_snap).await.unwrap(),
        catalog.schema(&base, base_snap).await.unwrap(),
        "no projection = full base schema"
    );

    // Rejections. Create-only: redefining is Conflict.
    assert!(matches!(
        catalog.define_view(vdef.clone()).await,
        Err(ControlPlaneError::Conflict(_))
    ));
    // Name collision with a physical table is Conflict.
    assert!(matches!(
        catalog
            .define_view(ViewDef {
                view: base.clone(),
                base: base.clone(),
                predicate: None,
                columns: None,
            })
            .await,
        Err(ControlPlaneError::Conflict(_) | ControlPlaneError::Validation(_))
    ));
    // Name collision with a DIFFERENT existing physical table (base is a THIRD table),
    // not the self-referential case above — pins the `view_is_live_table` Conflict branch
    // on its own, unconfounded with the view==base identity. Seed the other table first.
    let other = TableRef {
        schema: "main".into(),
        name: "orders".into(),
    };
    seeder
        .seed(SeedSpec {
            table: other.clone(),
            columns: vec![SeedColumn {
                name: "id".into(),
                ty: "long".into(),
                nullable: false,
            }],
            row_batches: vec![1],
        })
        .await;
    assert!(
        matches!(
            catalog
                .define_view(ViewDef {
                    view: other.clone(),
                    base: base.clone(),
                    predicate: None,
                    columns: None,
                })
                .await,
            Err(ControlPlaneError::Conflict(_))
        ),
        "a view whose name collides with a different physical table is Conflict"
    );
    // Missing base is NotFound.
    assert!(matches!(
        catalog
            .define_view(ViewDef {
                view: TableRef {
                    schema: "gov".into(),
                    name: "orphan".into(),
                },
                base: TableRef {
                    schema: "main".into(),
                    name: "nope".into(),
                },
                predicate: None,
                columns: None,
            })
            .await,
        Err(ControlPlaneError::NotFound(_))
    ));
    // View-over-view is Validation.
    assert!(matches!(
        catalog
            .define_view(ViewDef {
                view: TableRef {
                    schema: "gov".into(),
                    name: "nested".into(),
                },
                base: view.clone(),
                predicate: None,
                columns: None,
            })
            .await,
        Err(ControlPlaneError::Validation(_))
    ));
    // Bad predicate column / bad projection column are Validation.
    assert!(matches!(
        catalog
            .define_view(ViewDef {
                view: TableRef {
                    schema: "gov".into(),
                    name: "badpred".into(),
                },
                base: base.clone(),
                predicate: Some(RowFilter::Compare {
                    property: "ghost".into(),
                    op: CompareOp::Eq,
                    value: ScalarValue::Text("x".into()),
                }),
                columns: None,
            })
            .await,
        Err(ControlPlaneError::Validation(_))
    ));
    assert!(matches!(
        catalog
            .define_view(ViewDef {
                view: TableRef {
                    schema: "gov".into(),
                    name: "badproj".into(),
                },
                base: base.clone(),
                predicate: None,
                columns: Some(vec!["ghost".into()]),
            })
            .await,
        Err(ControlPlaneError::Validation(_))
    ));

    // drop_view removes it; unknown drop is NotFound.
    catalog.drop_view(&full).await.expect("drop_view");
    assert_eq!(catalog.get_view(&full).await.unwrap(), None);
    assert!(matches!(
        catalog.drop_view(&full).await,
        Err(ControlPlaneError::NotFound(_))
    ));
    assert!(
        matches!(
            catalog.current_snapshot(&full).await,
            Err(ControlPlaneError::NotFound(_)),
        ),
        "a dropped view no longer resolves"
    );
}

/// Contract for the `Auth` ops. `a` must be freshly empty. Bound on `Acl` too so
/// we can prove `create_user` made the subject a real ACL principal.
pub async fn auth_contract<A: Auth + Acl>(a: &A) {
    let sid = |s: &str| SubjectId(s.to_string());
    let h = |b: u8| -> [u8; 32] { [b; 32] };

    // Fresh store: no users.
    assert!(!a.has_any_user().await.unwrap());

    // --- bootstrap sealing: one-way ---
    assert!(
        !a.is_bootstrap_sealed().await.unwrap(),
        "fresh CP is not sealed"
    );
    a.seal_bootstrap().await.unwrap();
    assert!(
        a.is_bootstrap_sealed().await.unwrap(),
        "sealed after seal_bootstrap"
    );
    assert!(
        matches!(
            a.seal_bootstrap().await,
            Err(control_plane_core::ControlPlaneError::Conflict(_))
        ),
        "second seal is a Conflict, never a silent success"
    );

    // --- create_user ---
    a.create_user(&NewUser {
        subject_id: sid("u-alice"),
        username: "alice".into(),
        password_phc: phc("phc-alice"),
    })
    .await
    .unwrap();
    assert!(a.has_any_user().await.unwrap());

    // create_user ensured the ACL subject: assigning a role must succeed (it
    // returns NotFound for an unknown subject).
    a.define_role(&RoleId("r".into())).await.unwrap();
    a.assign_role(&sid("u-alice"), &RoleId("r".into()))
        .await
        .unwrap();

    // duplicate username → Conflict
    let dup = a
        .create_user(&NewUser {
            subject_id: sid("u-other"),
            username: "alice".into(),
            password_phc: phc("phc-other"),
        })
        .await;
    assert!(matches!(dup, Err(ControlPlaneError::Conflict(_))));

    // --- find_password_credential ---
    let cred = a.find_password_credential("alice").await.unwrap().unwrap();
    assert_eq!(cred.subject_id, sid("u-alice"));
    assert_eq!(cred.password_phc.expose(), "phc-alice");
    assert!(a.find_password_credential("ghost").await.unwrap().is_none());

    // --- sessions ---
    let now = OffsetDateTime::now_utc();
    let future = now + time::Duration::hours(1);
    a.create_session(&sid("u-alice"), &h(1), future)
        .await
        .unwrap();

    // resolve while unexpired
    assert_eq!(
        a.resolve_session(&h(1), now).await.unwrap(),
        Some(sid("u-alice"))
    );
    // unknown token → None
    assert!(a.resolve_session(&h(9), now).await.unwrap().is_none());
    // expiry boundary: at/after expires_at → None
    assert!(
        a.resolve_session(&h(1), now + time::Duration::hours(2))
            .await
            .unwrap()
            .is_none()
    );

    // revoke is effective and idempotent
    a.revoke_session(&h(1)).await.unwrap();
    assert!(a.resolve_session(&h(1), now).await.unwrap().is_none());
    a.revoke_session(&h(1)).await.unwrap(); // no-op, no error

    // --- user management: list ---
    // alice (created above) plus a second user; both appear, no verifier surfaced.
    a.create_user(&NewUser {
        subject_id: sid("u-bob"),
        username: "bob".into(),
        password_phc: phc("phc-bob"),
    })
    .await
    .unwrap();
    let listed = a.list_users(PageReq::unbounded()).await.unwrap();
    let names: Vec<String> = listed.items.iter().map(|u| u.username.clone()).collect();
    assert!(names.contains(&"alice".to_string()));
    assert!(names.contains(&"bob".to_string()));
    assert!(
        listed.items.iter().all(|u| !u.disabled),
        "all active initially"
    );

    // --- disable: login + session both rejected ---
    // Give bob a live session, then disable bob.
    let now2 = OffsetDateTime::now_utc();
    let future2 = now2 + time::Duration::hours(1);
    a.create_session(&sid("u-bob"), &h(7), future2)
        .await
        .unwrap();
    assert_eq!(
        a.resolve_session(&h(7), now2).await.unwrap(),
        Some(sid("u-bob")),
        "session resolves while active"
    );
    a.set_user_disabled("bob", true).await.unwrap();
    // login lookup now hides bob (uniform None)
    assert!(
        a.find_password_credential("bob").await.unwrap().is_none(),
        "disabled user not returned for login"
    );
    // the pre-existing session is rejected (revoked + disabled-honoring resolve)
    assert!(
        a.resolve_session(&h(7), now2).await.unwrap().is_none(),
        "disabled user's session rejected"
    );
    // the listing reflects disabled state
    let listed = a.list_users(PageReq::unbounded()).await.unwrap();
    assert!(
        listed
            .items
            .iter()
            .any(|u| u.username == "bob" && u.disabled),
        "bob shows disabled"
    );

    // --- enable: login works again (a fresh login, not a resurrected session) ---
    a.set_user_disabled("bob", false).await.unwrap();
    let cred = a.find_password_credential("bob").await.unwrap().unwrap();
    assert_eq!(cred.subject_id, sid("u-bob"));

    // --- set_user_disabled on unknown user → NotFound ---
    assert!(matches!(
        a.set_user_disabled("ghost", true).await,
        Err(ControlPlaneError::NotFound(_))
    ));
}

/// Contract for the service-account + service-token `Auth` ops. `a` must be freshly
/// empty. Bound on `Acl` too so we can prove `create_service_account` made the
/// subject a real ACL principal (role assignment succeeds).
pub async fn service_account_contract<A: Auth + Acl>(a: &A) {
    let sid = |s: &str| SubjectId(s.to_string());
    let h = |b: u8| -> [u8; 32] { [b; 32] };
    let now = OffsetDateTime::now_utc();
    let future = now + time::Duration::hours(1);

    // --- create_service_account ---
    a.create_service_account(&NewServiceAccount {
        subject_id: sid("svc-etl"),
        name: "nightly-etl".into(),
    })
    .await
    .unwrap();

    // create_service_account ensured the ACL subject: assigning a role succeeds
    // (it returns NotFound for an unknown subject), proving ACL parity with a user.
    a.define_role(&RoleId("r".into())).await.unwrap();
    a.assign_role(&sid("svc-etl"), &RoleId("r".into()))
        .await
        .unwrap();

    // duplicate name → Conflict
    let dup = a
        .create_service_account(&NewServiceAccount {
            subject_id: sid("svc-other"),
            name: "nightly-etl".into(),
        })
        .await;
    assert!(matches!(dup, Err(ControlPlaneError::Conflict(_))));

    // subject_id must not overlap the human-user namespace: creating a service
    // account whose subject_id already belongs to a user → Conflict, so a minted
    // token can never authenticate as an existing user's subject.
    a.create_user(&NewUser {
        subject_id: sid("human-1"),
        username: "human-1".into(),
        password_phc: phc("phc"),
    })
    .await
    .unwrap();
    let clash = a
        .create_service_account(&NewServiceAccount {
            subject_id: sid("human-1"),
            name: "human-1-svc".into(),
        })
        .await;
    assert!(
        matches!(clash, Err(ControlPlaneError::Conflict(_))),
        "a service account cannot adopt an existing user's subject_id"
    );

    // list_service_accounts returns the account metadata (name), never a token.
    let accounts = a.list_service_accounts(PageReq::unbounded()).await.unwrap();
    assert_eq!(accounts.len(), 1);
    assert_eq!(accounts.items[0].name, "nightly-etl");
    assert_eq!(accounts.items[0].subject_id, sid("svc-etl"));

    // --- create_service_token / resolve ---
    a.create_service_token(&sid("svc-etl"), &h(1), "primary", future)
        .await
        .unwrap();
    assert_eq!(
        a.resolve_service_token(&h(1), now).await.unwrap(),
        Some(sid("svc-etl")),
        "a live token resolves to its account"
    );

    // minting for an unknown account → NotFound
    assert!(matches!(
        a.create_service_token(&sid("ghost"), &h(2), "x", future)
            .await,
        Err(ControlPlaneError::NotFound(_))
    ));

    // unknown token hash → None
    assert!(a.resolve_service_token(&h(9), now).await.unwrap().is_none());

    // expired (expires_at <= now) → None
    assert!(
        a.resolve_service_token(&h(1), now + time::Duration::hours(2))
            .await
            .unwrap()
            .is_none(),
        "an expired token does not resolve"
    );

    // rotation: a second live token overlaps the first.
    a.create_service_token(&sid("svc-etl"), &h(3), "rotated", future)
        .await
        .unwrap();
    assert_eq!(
        a.resolve_service_token(&h(3), now).await.unwrap(),
        Some(sid("svc-etl"))
    );

    // list_service_tokens returns BOTH, metadata only (label/expiry), never the raw
    // token — the type has no plaintext field. Scoped to the account's subject.
    let tokens = a
        .list_service_tokens(&sid("svc-etl"), PageReq::unbounded())
        .await
        .unwrap();
    assert_eq!(tokens.len(), 2, "both minted tokens are listed");
    let labels: HashSet<String> = tokens.items.iter().map(|t| t.label.clone()).collect();
    assert_eq!(
        labels,
        ["primary", "rotated"]
            .iter()
            .map(|s| s.to_string())
            .collect()
    );
    assert!(
        tokens.items.iter().all(|t| t.revoked_at.is_none()),
        "neither token is revoked yet"
    );

    // --- revoke (idempotent; reflected in resolve) ---
    a.revoke_service_token(&h(1)).await.unwrap();
    assert!(
        a.resolve_service_token(&h(1), now).await.unwrap().is_none(),
        "a revoked token does not resolve"
    );
    assert_eq!(
        a.resolve_service_token(&h(3), now).await.unwrap(),
        Some(sid("svc-etl")),
        "revoking one token leaves the other live"
    );
    a.revoke_service_token(&h(1)).await.unwrap(); // idempotent no-op

    // the revoked token still lists, now with revoked_at set.
    let after = a
        .list_service_tokens(&sid("svc-etl"), PageReq::unbounded())
        .await
        .unwrap();
    let revoked = after
        .items
        .iter()
        .find(|t| t.token_sha256 == h(1))
        .expect("revoked token still listed");
    assert!(revoked.revoked_at.is_some(), "revoked_at recorded");

    // tokens are scoped: an account with no tokens lists empty.
    a.create_service_account(&NewServiceAccount {
        subject_id: sid("svc-empty"),
        name: "empty".into(),
    })
    .await
    .unwrap();
    assert!(
        a.list_service_tokens(&sid("svc-empty"), PageReq::unbounded())
            .await
            .unwrap()
            .is_empty()
    );
}

/// Contract for the password-lifecycle `Auth` ops (update, per-subject session
/// revoke, failed-login lockout). `a` must be freshly empty.
pub async fn password_lifecycle_contract<A: Auth + Acl>(a: &A) {
    let sid = |s: &str| SubjectId(s.to_string());
    let h = |b: u8| -> [u8; 32] { [b; 32] };

    a.create_user(&NewUser {
        subject_id: sid("u-al"),
        username: "al".into(),
        password_phc: phc("phc-1"),
    })
    .await
    .unwrap();

    // --- update_password round-trip (keyed by subject) ---
    let al = sid("u-al");
    let got = a.password_phc_for_subject(&al).await.unwrap();
    assert_eq!(got.map(Redacted::into_inner), Some("phc-1".to_owned()));
    a.update_password(&al, &phc("phc-2")).await.unwrap();
    let got = a.password_phc_for_subject(&al).await.unwrap();
    assert_eq!(
        got.map(Redacted::into_inner),
        Some("phc-2".to_owned()),
        "update replaced the stored PHC"
    );
    // the login read reflects the new PHC too
    let cred = a.find_password_credential("al").await.unwrap().unwrap();
    assert_eq!(cred.password_phc.expose(), "phc-2");
    assert!(cred.locked_until.is_none(), "unlocked by default");
    // unknown subject → NotFound
    assert!(matches!(
        a.update_password(&sid("ghost"), &phc("x")).await,
        Err(ControlPlaneError::NotFound(_))
    ));
    assert!(
        a.password_phc_for_subject(&sid("ghost"))
            .await
            .unwrap()
            .is_none()
    );

    // --- revoke_subject_sessions (keep one / all) ---
    let now = OffsetDateTime::now_utc();
    let future = now + time::Duration::hours(1);
    a.create_session(&sid("u-al"), &h(1), future).await.unwrap();
    a.create_session(&sid("u-al"), &h(2), future).await.unwrap();
    a.create_session(&sid("u-al"), &h(3), future).await.unwrap();
    // keep h(2): the others are revoked, h(2) survives
    a.revoke_subject_sessions(&sid("u-al"), Some(&h(2)))
        .await
        .unwrap();
    assert!(a.resolve_session(&h(1), now).await.unwrap().is_none());
    assert_eq!(
        a.resolve_session(&h(2), now).await.unwrap(),
        Some(sid("u-al")),
        "kept session survives"
    );
    assert!(a.resolve_session(&h(3), now).await.unwrap().is_none());
    // revoke all
    a.revoke_subject_sessions(&sid("u-al"), None).await.unwrap();
    assert!(a.resolve_session(&h(2), now).await.unwrap().is_none());

    // --- lockout: threshold, window reset, clear-on-success ---
    let policy = LockoutPolicy {
        threshold: 3,
        window: time::Duration::minutes(10),
        lockout_duration: time::Duration::minutes(15),
    };
    let t0 = OffsetDateTime::now_utc();
    // two failures inside the window: not yet locked
    a.record_failed_login("al", t0, policy).await.unwrap();
    a.record_failed_login("al", t0 + time::Duration::seconds(1), policy)
        .await
        .unwrap();
    assert!(
        a.find_password_credential("al")
            .await
            .unwrap()
            .unwrap()
            .locked_until
            .is_none(),
        "below threshold: not locked"
    );
    // third failure reaches the threshold → locked, lock in the future
    let t_lock = t0 + time::Duration::seconds(2);
    a.record_failed_login("al", t_lock, policy).await.unwrap();
    let locked = a
        .find_password_credential("al")
        .await
        .unwrap()
        .unwrap()
        .locked_until
        .expect("locked at threshold");
    assert!(locked > t_lock, "lock expiry is in the future");

    // reset clears the lock + counter
    a.reset_failed_logins("al").await.unwrap();
    assert!(
        a.find_password_credential("al")
            .await
            .unwrap()
            .unwrap()
            .locked_until
            .is_none(),
        "reset cleared the lock"
    );

    // stale window: a failure far past the window resets the counter to 1, so a
    // single later failure does not lock.
    a.record_failed_login("al", t0, policy).await.unwrap();
    a.record_failed_login("al", t0 + time::Duration::seconds(1), policy)
        .await
        .unwrap();
    let stale = t0 + time::Duration::hours(2); // > window since last failure
    a.record_failed_login("al", stale, policy).await.unwrap();
    assert!(
        a.find_password_credential("al")
            .await
            .unwrap()
            .unwrap()
            .locked_until
            .is_none(),
        "stale window reset the count instead of locking"
    );

    // record/reset on an unknown username are no-ops (lockout protects existing
    // accounts only), never an error.
    a.record_failed_login("ghost", t0, policy).await.unwrap();
    a.reset_failed_logins("ghost").await.unwrap();
}

/// Both-adapter contract for type-existence validation on the three loom-owned
/// write paths that store a reference to an ontology type: `Acl::grant`,
/// `Acl::set_policy`, and `Ontology::define_action`. Each must reject a
/// non-existent type with `ControlPlaneError::Validation`, identically on the
/// Postgres adapter and the in-memory fake. `cp` must be freshly empty.
pub async fn existence_validation_contract<CP: Acl + Ontology>(cp: &CP) {
    let rid = |s: &str| RoleId(s.to_string());
    let tn = |s: &str| TypeName(s.to_string());
    let ttype = |s: &str| PolicyTarget::Type(TypeName(s.to_string()));
    let policy = |target: PolicyTarget, row_filter: Option<RowFilter>| Policy {
        target,
        row_filter,
        deny_columns: vec![],
        mask_columns: vec![],
    };

    // Seed a type `T` and a role `R`.
    define_min_type(cp, "T", &["col"]).await;
    cp.define_role(&rid("R")).await.unwrap();

    // grant: an existing Type is accepted; an unknown Type is a Validation error.
    cp.grant(&rid("R"), Action::Read, ttype("T"), Effect::Allow)
        .await
        .expect("grant on existing type");
    assert!(
        matches!(
            cp.grant(&rid("R"), Action::Read, ttype("Nope"), Effect::Allow)
                .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "grant on unknown type rejected"
    );

    // set_policy: an existing Type is accepted with and without a row_filter; an
    // unknown Type is rejected (even with no row_filter — the always-check).
    cp.set_policy(&rid("R"), Action::Read, policy(ttype("T"), None))
        .await
        .expect("set_policy on existing type, no row_filter");
    cp.set_policy(
        &rid("R"),
        Action::Read,
        policy(
            ttype("T"),
            Some(RowFilter::Compare {
                property: "col".into(),
                op: CompareOp::Eq,
                value: ScalarValue::Text("x".into()),
            }),
        ),
    )
    .await
    .expect("set_policy on existing type, with row_filter");
    assert!(
        matches!(
            cp.set_policy(&rid("R"), Action::Read, policy(ttype("Nope"), None))
                .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "set_policy on unknown type rejected even without a row_filter"
    );

    // define_action: an existing target type is accepted; an unknown one is rejected.
    cp.define_action(ActionDef::single_step(
        ActionName("act".into()),
        tn("T"),
        ActionKind::Insert,
        vec![],
        vec![],
    ))
    .await
    .expect("define_action on existing target");
    assert!(
        matches!(
            cp.define_action(ActionDef::single_step(
                ActionName("actBad".into()),
                tn("Nope"),
                ActionKind::Insert,
                vec![],
                vec![],
            ))
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "define_action on unknown target type rejected"
    );

    // define-time validation of action `downstream` job templates (slice 4): an unknown
    // job `kind`, a payload `@self.<prop>` ref to a non-existent property, and `@self.id`
    // against an identity-less target must each be rejected as Validation. Seed an
    // identity-bearing `Widget` (so `@self.id` resolves) and a no-identity `Blob` (so it
    // does not — the `id` property exists iff identity is declared).
    cp.define_type(
        ObjectType::build("Widget", ("main", "widget"))
            .prop_req("id", "Long")
            .prop("sku", "String")
            .identity("id")
            .done(),
    )
    .await
    .expect("define Widget type");
    cp.define_type(
        ObjectType::build("Blob", ("main", "blob"))
            .prop("data", "String")
            .done(),
    )
    .await
    .expect("define Blob type");
    // downstream kind must be in the allowlist.
    assert!(
        matches!(
            cp.define_action(
                ActionDef::single_step(
                    ActionName("badKind".into()),
                    tn("Widget"),
                    ActionKind::Insert,
                    vec![],
                    vec![],
                )
                .downstream(vec![JobTemplate {
                    kind: "no_such_kind".into(),
                    payload: serde_json::json!({}),
                }])
            )
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "unknown downstream job kind rejected at define time"
    );
    // @self.<prop> must name a column the action writes (a param or assignment) — this
    // empty-params/empty-assignments action writes nothing, so `nope` (not even a real
    // property) is rejected.
    assert!(
        matches!(
            cp.define_action(
                ActionDef::single_step(
                    ActionName("badRef".into()),
                    tn("Widget"),
                    ActionKind::Insert,
                    vec![],
                    vec![],
                )
                .downstream(vec![JobTemplate {
                    kind: "transform".into(),
                    payload: serde_json::json!({ "x": "@self.nope" }),
                }])
            )
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "payload @self.<unknown prop> rejected at define time"
    );
    // @self.<real-but-unwritten prop>: `sku` IS a real Widget property, but this action's
    // params produce only `id` — `sku` is not a produced column, so it's rejected. This is
    // the discriminating case for produced-columns validation: the old full-ObjectType check
    // would have accepted it (sku exists on Widget), silently degrading to the literal
    // string `@self.sku` at runtime since the resolver only sees the written row.
    assert!(
        matches!(
            cp.define_action(
                ActionDef::single_step(
                    ActionName("unwrittenProp".into()),
                    tn("Widget"),
                    ActionKind::Insert,
                    vec![ParamDef::new("id", "Long").required()],
                    vec![],
                )
                .downstream(vec![JobTemplate {
                    kind: "transform".into(),
                    payload: serde_json::json!({ "x": "@self.sku" }),
                }])
            )
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "@self.<real-but-unwritten prop> rejected at define time (validated against produced \
         columns, not the full schema)"
    );
    // @self.id must name a produced column too — this empty-params action on Blob (no
    // identity) writes nothing, so `id` is not a produced column (also not a real property).
    assert!(
        matches!(
            cp.define_action(
                ActionDef::single_step(
                    ActionName("needsId".into()),
                    tn("Blob"),
                    ActionKind::Insert,
                    vec![],
                    vec![],
                )
                .downstream(vec![JobTemplate {
                    kind: "transform".into(),
                    payload: serde_json::json!({ "id": "@self.id" }),
                }])
            )
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "@self.id on an identity-less target rejected at define time"
    );

    // Deferred boundary: `Table` targets are NOT existence-checked, so a Table grant
    // must still be accepted.
    cp.grant(
        &rid("R"),
        Action::Read,
        PolicyTarget::Table(TableRef {
            schema: "main".into(),
            name: "raw".into(),
        }),
        Effect::Allow,
    )
    .await
    .expect("Table targets are not existence-checked");
}

/// Contract for the `Lineage` ops, including the first cross-concern atomic unit
/// (`emit` + `enqueue` in one `Tx`). `cp` must be freshly empty.
pub async fn lineage_contract<CP: ControlPlane + Lineage + Queue>(cp: &CP) {
    let ds = |ns: &str, n: &str| DatasetRef {
        namespace: ns.to_string(),
        name: n.to_string(),
    };
    // A fixed whole-second timestamp so the pg `timestamptz` round-trip is exact.
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let set = |p: Page<DatasetRef>| p.into_iter().collect::<HashSet<_>>();

    // --- emit -> events_for round-trips the envelope + opaque payload ---
    let run = RunId(uuid::Uuid::new_v4());
    let event = LineageEvent {
        run_id: run,
        event_type: EventType::Complete,
        event_time: ts,
        inputs: vec![ds("warehouse", "main.a"), ds("warehouse", "main.b")],
        outputs: vec![ds("warehouse", "main.c")],
        payload: serde_json::json!({"eventType": "COMPLETE", "run": {"runId": run.0.to_string()}}),
    };
    cp.emit(event.clone()).await.expect("emit");

    let got = cp
        .events_for(&run, PageReq::unbounded())
        .await
        .expect("events_for");
    assert_eq!(
        got.items,
        vec![event.clone()],
        "envelope + payload round-trip intact"
    );
    assert!(
        cp.events_for(&RunId(uuid::Uuid::new_v4()), PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "unknown run -> empty"
    );

    // --- one-hop graph via per-event co-membership ---
    assert_eq!(
        set(cp
            .upstream(&ds("warehouse", "main.c"), 1, PageReq::unbounded())
            .await
            .unwrap()),
        [ds("warehouse", "main.a"), ds("warehouse", "main.b")]
            .into_iter()
            .collect::<HashSet<_>>()
    );
    assert_eq!(
        set(cp
            .downstream(&ds("warehouse", "main.a"), 1, PageReq::unbounded())
            .await
            .unwrap()),
        [ds("warehouse", "main.c")]
            .into_iter()
            .collect::<HashSet<_>>()
    );
    assert_eq!(
        set(cp
            .downstream(&ds("warehouse", "main.b"), 1, PageReq::unbounded())
            .await
            .unwrap()),
        [ds("warehouse", "main.c")]
            .into_iter()
            .collect::<HashSet<_>>()
    );
    assert!(
        cp.downstream(&ds("warehouse", "main.c"), 1, PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "nothing consumes c -> no downstream"
    );
    assert!(
        cp.upstream(&ds("warehouse", "main.a"), 1, PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "nothing produces a -> no upstream"
    );
    assert!(
        cp.upstream(&ds("warehouse", "main.missing"), 1, PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "unknown dataset -> empty"
    );

    // multiple events for one run come back in emit order
    let run2 = RunId(uuid::Uuid::new_v4());
    let start = LineageEvent {
        run_id: run2,
        event_type: EventType::Start,
        event_time: ts,
        inputs: vec![],
        outputs: vec![],
        payload: serde_json::json!({"eventType": "START"}),
    };
    let complete = LineageEvent {
        run_id: run2,
        event_type: EventType::Complete,
        event_time: ts,
        inputs: vec![ds("warehouse", "main.c")],
        outputs: vec![ds("ontology", "Customer")],
        payload: serde_json::json!({"eventType": "COMPLETE"}),
    };
    cp.emit(start.clone()).await.unwrap();
    cp.emit(complete.clone()).await.unwrap();
    assert_eq!(
        cp.events_for(&run2, PageReq::unbounded())
            .await
            .unwrap()
            .items,
        vec![start, complete],
        "events returned in emit order"
    );
    // graph spans namespaces (physical -> ontology)
    assert_eq!(
        set(cp
            .downstream(&ds("warehouse", "main.c"), 1, PageReq::unbounded())
            .await
            .unwrap()),
        [ds("ontology", "Customer")]
            .into_iter()
            .collect::<HashSet<_>>()
    );

    // --- the headline cross-concern atomicity test: emit + enqueue in one Tx ---
    let kinds = vec!["lineage-test".to_string()];

    // rollback -> neither the event nor the job is visible
    let rolled = RunId(uuid::Uuid::new_v4());
    {
        let mut tx = cp.begin().await.expect("begin");
        tx.emit(LineageEvent {
            run_id: rolled,
            event_type: EventType::Complete,
            event_time: ts,
            inputs: vec![],
            outputs: vec![ds("warehouse", "main.rolled")],
            payload: serde_json::json!({}),
        })
        .await
        .unwrap();
        tx.enqueue(NewJob {
            kind: "lineage-test".into(),
            payload: serde_json::json!({}),
            run_at: None,
            priority: 0,
        })
        .await
        .unwrap();
        tx.rollback().await.expect("rollback");
    }
    assert!(
        cp.events_for(&rolled, PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "rolled-back emit is not visible"
    );
    assert!(
        cp.dequeue(&kinds, "w").await.unwrap().is_none(),
        "rolled-back enqueue is not visible"
    );

    // commit -> both the event and the job are visible
    let committed = RunId(uuid::Uuid::new_v4());
    {
        let mut tx = cp.begin().await.expect("begin");
        tx.emit(LineageEvent {
            run_id: committed,
            event_type: EventType::Complete,
            event_time: ts,
            inputs: vec![],
            outputs: vec![ds("warehouse", "main.committed")],
            payload: serde_json::json!({}),
        })
        .await
        .unwrap();
        tx.enqueue(NewJob {
            kind: "lineage-test".into(),
            payload: serde_json::json!({}),
            run_at: None,
            priority: 0,
        })
        .await
        .unwrap();
        let _ = tx.commit().await.expect("commit");
    }
    assert_eq!(
        cp.events_for(&committed, PageReq::unbounded())
            .await
            .unwrap()
            .len(),
        1,
        "committed emit is visible"
    );
    assert!(
        cp.dequeue(&kinds, "w").await.unwrap().is_some(),
        "committed enqueue is visible"
    );
}

/// Contract: transitive closure with a depth cap and cycle termination. Run against
/// every `Lineage` adapter.
pub async fn lineage_closure_contract<CP: Lineage>(cp: &CP) {
    let ds = |ns: &str, n: &str| DatasetRef {
        namespace: ns.to_string(),
        name: n.to_string(),
    };
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let set = |p: Page<DatasetRef>| p.into_iter().collect::<HashSet<_>>();
    let edge = |inp: DatasetRef, out: DatasetRef| LineageEvent {
        run_id: RunId(uuid::Uuid::new_v4()),
        event_type: EventType::Complete,
        event_time: ts,
        inputs: vec![inp],
        outputs: vec![out],
        payload: serde_json::json!({}),
    };

    // chain  A -> B -> C -> D  (each event: input -> output)
    let (a, b, c, d) = (
        ds("w", "clo.a"),
        ds("w", "clo.b"),
        ds("w", "clo.c"),
        ds("w", "clo.d"),
    );
    cp.emit(edge(a.clone(), b.clone())).await.unwrap();
    cp.emit(edge(b.clone(), c.clone())).await.unwrap();
    cp.emit(edge(c.clone(), d.clone())).await.unwrap();

    // upstream (ancestry) of D
    assert_eq!(
        set(cp.upstream(&d, 1, PageReq::unbounded()).await.unwrap()),
        [c.clone()].into_iter().collect(),
        "depth=1 is one hop"
    );
    assert_eq!(
        set(cp.upstream(&d, 2, PageReq::unbounded()).await.unwrap()),
        [b.clone(), c.clone()].into_iter().collect(),
        "depth=2 = two hops"
    );
    assert_eq!(
        set(cp.upstream(&d, 3, PageReq::unbounded()).await.unwrap()),
        [a.clone(), b.clone(), c.clone()].into_iter().collect(),
        "depth=3 = full ancestry"
    );
    // downstream (descendancy) of A
    assert_eq!(
        set(cp.downstream(&a, 3, PageReq::unbounded()).await.unwrap()),
        [b.clone(), c.clone(), d.clone()].into_iter().collect(),
        "downstream closure of A"
    );

    // depth cap + zero depth are rejected (never an unbounded walk)
    assert!(
        matches!(
            cp.upstream(&d, LINEAGE_MAX_DEPTH + 1, PageReq::unbounded())
                .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "over-cap depth rejected"
    );
    assert!(
        matches!(
            cp.upstream(&d, 0, PageReq::unbounded()).await,
            Err(ControlPlaneError::Validation(_))
        ),
        "zero depth rejected"
    );

    // cycle  P -> Q -> R -> P  terminates and returns the finite reachable set
    let (p, q, r) = (ds("w", "cyc.p"), ds("w", "cyc.q"), ds("w", "cyc.r"));
    cp.emit(edge(p.clone(), q.clone())).await.unwrap();
    cp.emit(edge(q.clone(), r.clone())).await.unwrap();
    cp.emit(edge(r.clone(), p.clone())).await.unwrap();
    assert_eq!(
        set(cp
            .upstream(&p, LINEAGE_MAX_DEPTH, PageReq::unbounded())
            .await
            .unwrap()),
        [q.clone(), r.clone()].into_iter().collect(),
        "cyclic upstream terminates; seed P excluded"
    );
}

/// Contract: cursor pagination on dataset closure and `events_for`. Run against
/// every `Lineage` adapter.
pub async fn lineage_pagination_contract<CP: Lineage>(cp: &CP) {
    let ds = |ns: &str, n: &str| DatasetRef {
        namespace: ns.to_string(),
        name: n.to_string(),
    };
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();

    // fan-out: 7 inputs each feeding one output Z (one event apiece)
    let z = ds("w", "pag.z");
    let inputs: Vec<DatasetRef> = (0..7).map(|i| ds("w", &format!("pag.in{i:02}"))).collect();
    for inp in &inputs {
        cp.emit(LineageEvent {
            run_id: RunId(uuid::Uuid::new_v4()),
            event_type: EventType::Complete,
            event_time: ts,
            inputs: vec![inp.clone()],
            outputs: vec![z.clone()],
            payload: serde_json::json!({}),
        })
        .await
        .unwrap();
    }

    // page upstream(Z) in pages of 3; every dataset exactly once, in sorted order
    let mut seen: Vec<DatasetRef> = Vec::new();
    let mut after: Option<control_plane_core::Cursor> = None;
    loop {
        let req = PageReq {
            after: after.clone(),
            limit: Some(3),
        };
        let page = cp.upstream(&z, 1, req).await.unwrap();
        assert!(page.items.len() <= 3, "page never exceeds limit");
        seen.extend(page.items.iter().cloned());
        match page.next {
            Some(cur) => after = Some(cur),
            None => break,
        }
    }
    let mut expected = inputs.clone();
    expected.sort();
    assert_eq!(
        seen, expected,
        "paged upstream returns every dataset once, in stable order"
    );

    // events_for pagination: a run with 5 events, pages of 2
    let run = RunId(uuid::Uuid::new_v4());
    for i in 0..5 {
        cp.emit(LineageEvent {
            run_id: run,
            event_type: EventType::Running,
            event_time: ts,
            inputs: vec![],
            outputs: vec![ds("w", &format!("ev.o{i}"))],
            payload: serde_json::json!({ "i": i }),
        })
        .await
        .unwrap();
    }
    let mut count = 0usize;
    let mut after: Option<control_plane_core::Cursor> = None;
    let ended_with_null;
    loop {
        let page = cp
            .events_for(
                &run,
                PageReq {
                    after: after.clone(),
                    limit: Some(2),
                },
            )
            .await
            .unwrap();
        assert!(page.items.len() <= 2, "events page never exceeds limit");
        count += page.items.len();
        match page.next {
            Some(cur) => after = Some(cur),
            None => {
                ended_with_null = true;
                break;
            }
        }
    }
    assert_eq!(
        count, 5,
        "all events returned across pages, none duplicated/dropped"
    );
    assert!(ended_with_null, "final page signals no next");
}

/// Contract: `runs_for` lists the distinct runs touching a dataset, newest-first,
/// with the matched role, and paginates. Run against every `Lineage` adapter.
pub async fn lineage_runs_for_contract<CP: Lineage>(cp: &CP) {
    let ds = |ns: &str, n: &str| DatasetRef {
        namespace: ns.to_string(),
        name: n.to_string(),
    };
    let at = |secs: i64| OffsetDateTime::from_unix_timestamp(1_700_000_000 + secs).unwrap();
    let target = ds("warehouse", "main.hist");

    // run A: produces the target (output role)
    let run_a = RunId(uuid::Uuid::new_v4());
    cp.emit(LineageEvent {
        run_id: run_a,
        event_type: EventType::Complete,
        event_time: at(0),
        inputs: vec![ds("warehouse", "main.src")],
        outputs: vec![target.clone()],
        payload: serde_json::json!({}),
    })
    .await
    .expect("emit a");

    // run B: consumes the target (input role), later in time
    let run_b = RunId(uuid::Uuid::new_v4());
    cp.emit(LineageEvent {
        run_id: run_b,
        event_type: EventType::Complete,
        event_time: at(10),
        inputs: vec![target.clone()],
        outputs: vec![ds("warehouse", "main.derived")],
        payload: serde_json::json!({}),
    })
    .await
    .expect("emit b");

    // an unrelated run that never touches the target
    cp.emit(LineageEvent {
        run_id: RunId(uuid::Uuid::new_v4()),
        event_type: EventType::Complete,
        event_time: at(20),
        inputs: vec![],
        outputs: vec![ds("warehouse", "main.other")],
        payload: serde_json::json!({}),
    })
    .await
    .expect("emit other");

    let all = cp
        .runs_for(&target, PageReq::unbounded())
        .await
        .expect("runs_for");
    let ids: Vec<RunId> = all.items.iter().map(|s| s.run_id).collect();
    assert_eq!(ids, vec![run_b, run_a], "newest-first, only touching runs");

    let by_id: std::collections::HashMap<RunId, &RunSummary> =
        all.items.iter().map(|s| (s.run_id, s)).collect();
    assert_eq!(by_id[&run_a].role, RunRole::Output, "run A produced target");
    assert_eq!(by_id[&run_b].role, RunRole::Input, "run B consumed target");
    assert_eq!(by_id[&run_a].latest_event_type, EventType::Complete);

    // unknown dataset -> empty
    assert!(
        cp.runs_for(&ds("warehouse", "main.nope"), PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "dataset in no event -> empty"
    );

    // pagination: page size 1 walks both runs without overlap
    let p1 = cp.runs_for(&target, PageReq::limit(1)).await.unwrap();
    assert_eq!(p1.items.len(), 1);
    assert_eq!(p1.items[0].run_id, run_b, "first page = newest");
    let cur = p1.next.clone().expect("a second page exists");
    let p2 = cp.runs_for(&target, PageReq::after(cur)).await.unwrap();
    assert_eq!(p2.items[0].run_id, run_a, "second page = older run");
}

/// Contract: `runs_for` collapses a run that touches a dataset via *several* events
/// to its NEWEST matched event (time + type), and reports role = Output when *any*
/// matched edge was an output. This is the case that differentiates the two
/// adapters' collapse (postgres `max(event_id)` over filtered edges vs memory
/// `max_idx` over matched events) and their role merge (`bool_or` vs `has_output
/// |=`) — the single-event-per-run seed in `lineage_runs_for_contract` exercises
/// neither. Run against every `Lineage` adapter.
pub async fn lineage_runs_for_collapse_contract<CP: Lineage>(cp: &CP) {
    let ds = |ns: &str, n: &str| DatasetRef {
        namespace: ns.to_string(),
        name: n.to_string(),
    };
    let at = |secs: i64| OffsetDateTime::from_unix_timestamp(1_700_000_000 + secs).unwrap();
    let target = ds("warehouse", "main.hist2");

    // One run touches the target as an output (older event) then an input (newer
    // event, a different type).
    let run = RunId(uuid::Uuid::new_v4());
    cp.emit(LineageEvent {
        run_id: run,
        event_type: EventType::Complete,
        event_time: at(0),
        inputs: vec![],
        outputs: vec![target.clone()],
        payload: serde_json::json!({}),
    })
    .await
    .expect("emit output edge");
    cp.emit(LineageEvent {
        run_id: run,
        event_type: EventType::Running,
        event_time: at(10),
        inputs: vec![target.clone()],
        outputs: vec![],
        payload: serde_json::json!({}),
    })
    .await
    .expect("emit input edge");

    let runs = cp
        .runs_for(&target, PageReq::unbounded())
        .await
        .expect("runs_for");
    assert_eq!(runs.items.len(), 1, "one run touched the target");
    assert_eq!(runs.items[0].run_id, run);
    assert_eq!(
        runs.items[0].latest_event_type,
        EventType::Running,
        "collapses to the newer matched event's type"
    );
    assert_eq!(
        runs.items[0].role,
        RunRole::Output,
        "role = Output when any matched edge was an output"
    );
}

/// Contract: `events_for` hydrates every event's inputs/outputs completely
/// and in ordinal order, however the adapter batches the reads (pins the
/// per-event-N+1 → `event_id = any($1)` collapse). `cp` must be freshly empty.
pub async fn events_for_hydration_contract<CP: Lineage>(cp: &CP) {
    let ds = |n: &str| DatasetRef {
        namespace: "w".to_string(),
        name: n.to_string(),
    };
    let run = RunId(uuid::Uuid::new_v4());
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    for i in 0..3 {
        cp.emit(LineageEvent {
            run_id: run,
            event_type: EventType::Complete,
            event_time: ts,
            inputs: vec![ds(&format!("in{i}.a")), ds(&format!("in{i}.b"))],
            outputs: vec![ds(&format!("out{i}.a")), ds(&format!("out{i}.b"))],
            payload: serde_json::json!({ "i": i }),
        })
        .await
        .unwrap();
    }
    let page = cp.events_for(&run, PageReq::unbounded()).await.unwrap();
    assert_eq!(page.items.len(), 3, "all three events returned in order");
    for (i, e) in page.items.iter().enumerate() {
        assert_eq!(
            e.inputs,
            vec![ds(&format!("in{i}.a")), ds(&format!("in{i}.b"))],
            "event {i}: inputs hydrated in ordinal order"
        );
        assert_eq!(
            e.outputs,
            vec![ds(&format!("out{i}.a")), ds(&format!("out{i}.b"))],
            "event {i}: outputs hydrated in ordinal order"
        );
    }
}

/// Contract for `Tx` isolation: while a transaction is open and uncommitted, the
/// autocommit read path observes none of its writes; on commit the whole unit
/// (enqueue + emit) becomes visible; on rollback nothing ever does. Deterministic —
/// the read happens on the same thread while the `Tx` handle is still alive (for pg
/// the read uses a distinct pool connection, so READ COMMITTED hides the open tx).
pub async fn tx_isolation_contract<CP: ControlPlane + Queue + Lineage>(cp: &CP) {
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let event = |run: RunId| LineageEvent {
        run_id: run,
        event_type: EventType::Complete,
        event_time: ts,
        inputs: vec![],
        outputs: vec![DatasetRef {
            namespace: "warehouse".into(),
            name: "main.out".into(),
        }],
        payload: serde_json::json!({}),
    };

    // --- commit path: invisible while open, both visible after commit ---
    let run = RunId(uuid::Uuid::new_v4());
    let kinds = vec!["tx-iso".to_string()];
    let mut tx = cp.begin().await.expect("begin");
    tx.enqueue(NewJob {
        kind: "tx-iso".into(),
        payload: serde_json::json!({}),
        run_at: None,
        priority: 0,
    })
    .await
    .expect("staged enqueue");
    tx.emit(event(run)).await.expect("staged emit");

    // Open + uncommitted: the autocommit read path sees neither write.
    assert!(
        cp.dequeue(&kinds, "reader").await.unwrap().is_none(),
        "uncommitted enqueue is invisible while the tx is open"
    );
    assert!(
        cp.events_for(&run, PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "uncommitted emit is invisible while the tx is open"
    );

    let _ = tx.commit().await.expect("commit");

    // After commit: the whole unit is visible.
    let job = cp
        .dequeue(&kinds, "reader")
        .await
        .unwrap()
        .expect("committed enqueue is visible");
    cp.complete(job.id).await.unwrap();
    assert_eq!(
        cp.events_for(&run, PageReq::unbounded())
            .await
            .unwrap()
            .len(),
        1,
        "committed emit is visible"
    );

    // --- rollback path: nothing ever becomes visible ---
    let run_rb = RunId(uuid::Uuid::new_v4());
    let kinds_rb = vec!["tx-iso-rb".to_string()];
    let mut tx = cp.begin().await.expect("begin");
    tx.enqueue(NewJob {
        kind: "tx-iso-rb".into(),
        payload: serde_json::json!({}),
        run_at: None,
        priority: 0,
    })
    .await
    .unwrap();
    tx.emit(event(run_rb)).await.unwrap();
    tx.rollback().await.expect("rollback");

    assert!(
        cp.dequeue(&kinds_rb, "reader").await.unwrap().is_none(),
        "rolled-back enqueue never becomes visible"
    );
    assert!(
        cp.events_for(&run_rb, PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "rolled-back emit never becomes visible"
    );
}

/// A commit that fails mid-apply must roll back EVERYTHING — queue, lineage, AND
/// catalog together — exactly like the postgres single `sqlx::Transaction`. We
/// stage an enqueue + emit alongside a compaction that will conflict (a named
/// expire target that is not live); the failed commit must leave neither the job
/// nor the event visible. Guards against a partial commit where queue/lineage were
/// applied before a later catalog op errored. See iss-memory-tx-not-atomic.
pub async fn tx_atomic_rollback_contract<CP: TableControlPlane + Queue + Lineage>(cp: &CP) {
    use control_plane_core::{DataFile, FileFormat, TableRef};
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_100).unwrap();
    let run = RunId(uuid::Uuid::new_v4());
    let kinds = vec!["tx-atomic".to_string()];

    let mut tx = cp.begin_table().await.expect("begin");
    tx.enqueue(NewJob {
        kind: "tx-atomic".into(),
        payload: serde_json::json!({}),
        run_at: None,
        priority: 0,
    })
    .await
    .expect("staged enqueue");
    tx.emit(LineageEvent {
        run_id: run,
        event_type: EventType::Complete,
        event_time: ts,
        inputs: vec![],
        outputs: vec![DatasetRef {
            namespace: "warehouse".into(),
            name: "main.tx_atomic".into(),
        }],
        payload: serde_json::json!({}),
    })
    .await
    .expect("staged emit");
    // A compaction whose expire target is not live -> Conflict at commit time.
    tx.compact_files(
        &TableRef {
            schema: "main".into(),
            name: "never_created".into(),
        },
        &["ghost.parquet".into()],
        &[DataFile {
            path: "d.parquet".into(),
            path_is_relative: true,
            file_format: FileFormat::Parquet,
            record_count: 1,
            file_size_bytes: 16,
            column_stats: vec![],
            parquet_footer_size: Some(10),
        }],
    )
    .await
    .expect("staged compaction");

    let res = tx.commit().await;
    assert!(
        res.is_err(),
        "commit must fail when a staged compaction conflicts"
    );

    // Nothing from the failed commit is visible — no partial commit across concerns.
    assert!(
        cp.dequeue(&kinds, "reader").await.unwrap().is_none(),
        "a failed commit must not leave the staged job visible"
    );
    assert!(
        cp.events_for(&run, PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "a failed commit must not leave the staged event visible"
    );
}

/// Contract for concurrent dequeue: N workers draining M jobs must claim each job
/// **exactly once** (no double-claim, none lost) — the `SKIP LOCKED` fairness guarantee.
/// `cp` is taken by value (`Clone + Send + Sync + 'static`) so clones move into spawned
/// tasks. A plain current-thread runtime suffices: the spawned tasks interleave at each
/// `dequeue().await`, so the pg adapter issues genuinely concurrent `SKIP LOCKED` queries.
pub async fn queue_concurrency_contract<CP>(cp: CP)
where
    CP: ControlPlane + Queue + Clone + Send + Sync + 'static,
{
    use std::collections::HashSet;

    let kind = "conc";
    let m: usize = 50; // jobs
    let n: usize = 8; // concurrent workers

    for _ in 0..m {
        cp.enqueue(NewJob {
            kind: kind.into(),
            payload: serde_json::json!({}),
            run_at: None,
            priority: 0,
        })
        .await
        .expect("enqueue");
    }

    let mut handles = Vec::new();
    for w in 0..n {
        let cp = cp.clone();
        let kinds = vec![kind.to_string()];
        handles.push(tokio::spawn(async move {
            let me = format!("w{w}");
            let mut claimed = Vec::new();
            while let Some(job) = cp.dequeue(&kinds, &me).await.expect("dequeue") {
                claimed.push(job.id);
                cp.complete(job.id).await.expect("complete");
            }
            claimed
        }));
    }

    let mut all = Vec::new();
    for h in handles {
        all.extend(h.await.expect("worker task"));
    }

    assert_eq!(
        all.len(),
        m,
        "every job claimed exactly once (none lost, none double-claimed)"
    );
    assert_eq!(
        all.iter().collect::<HashSet<_>>().len(),
        m,
        "no job claimed by two workers"
    );
}

/// Contract for the object-safe `ControlPlane` facade: every concern is reachable
/// through a `&dyn ControlPlane` accessor and dispatches to the live adapter impl.
/// `cp` must be freshly empty.
pub async fn control_plane_facade_contract<CP: ControlPlane>(cp: &CP) {
    // Erase to the trait object: everything below goes through the facade, not the
    // concrete adapter — that is the whole point of the accessors.
    let cp: &dyn ControlPlane = cp;

    // queue: a job enqueued through the facade is dequeued through the facade.
    let id = cp
        .queue()
        .enqueue(job("facade"))
        .await
        .expect("enqueue via facade");
    let j = cp
        .queue()
        .dequeue(&["facade".to_string()], "facade-worker")
        .await
        .expect("dequeue via facade")
        .expect("the enqueued job");
    assert_eq!(j.id, id, "facade queue() dispatches to the live queue");

    // ontology: empty on a fresh control plane, reached through the facade.
    let types = cp
        .ontology()
        .list_types(PageReq::unbounded())
        .await
        .expect("list_types via facade");
    assert!(
        types.is_empty(),
        "fresh ontology() is empty through the facade"
    );

    // acl: deny-by-default for an unknown subject, reached through the facade.
    let decision = cp
        .acl()
        .check(
            &SubjectId("nobody".into()),
            Action::Read,
            &PolicyTarget::Type(TypeName("Whatever".into())),
        )
        .await
        .expect("check via facade");
    assert_eq!(decision, Decision::Deny, "facade acl() denies by default");

    // lineage: no events for an unknown run, reached through the facade.
    let events = cp
        .lineage()
        .events_for(&RunId(uuid::Uuid::new_v4()), PageReq::unbounded())
        .await
        .expect("events_for via facade");
    assert!(
        events.is_empty(),
        "fresh lineage() has no events through the facade"
    );

    // catalog: the accessor is object-safe and returns a live trait object. Behavioral
    // catalog reads are covered by catalog_contract; binding the ref here keeps this
    // contract catalog-independent so the postgres facade test runs postgres-only.
    let _catalog: &(dyn Catalog + Send + Sync) = cp.catalog();

    // auth(): reachable through the facade; an unknown session resolves to None.
    let resolved = cp
        .auth()
        .resolve_session(&[0u8; 32], OffsetDateTime::now_utc())
        .await
        .expect("auth resolve through facade");
    assert!(resolved.is_none(), "unknown session must resolve to None");
}

/// Contract for the snapshot-commit primitive (`create_table` + `append_files` +
/// `emit` + `enqueue` all in one transaction). Proves the four-leg atomic unit.
/// `cp` must be freshly empty.
pub async fn snapshot_commit_contract<C>(cp: &C)
where
    C: control_plane_core::TableControlPlane
        + control_plane_core::Catalog
        + control_plane_core::Lineage
        + control_plane_core::Queue,
{
    use control_plane_core::{ColumnSpec, DataFile, FileFormat, PageReq, TableRef};
    let t = TableRef {
        schema: "main".into(),
        name: "events".into(),
    };
    // A fixed whole-second timestamp so the pg `timestamptz` round-trip is exact.
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let run = RunId(uuid::Uuid::new_v4());

    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(
        &t,
        &[ColumnSpec {
            name: "id".into(),
            ty: "long".into(),
            nullable: false,
        }],
    )
    .await
    .unwrap();
    tx.append_files(
        &t,
        &[DataFile {
            path: "a.parquet".into(),
            path_is_relative: true,
            file_format: FileFormat::Parquet,
            record_count: 3,
            file_size_bytes: 48,
            column_stats: vec![],
            parquet_footer_size: Some(10),
        }],
    )
    .await
    .unwrap();
    // Stage lineage emit in the same tx.
    tx.emit(LineageEvent {
        run_id: run,
        event_type: EventType::Complete,
        event_time: ts,
        inputs: vec![],
        outputs: vec![DatasetRef {
            namespace: "warehouse".into(),
            name: "main.events".into(),
        }],
        payload: serde_json::json!({"eventType": "COMPLETE"}),
    })
    .await
    .unwrap();
    // Stage a job enqueue in the same tx.
    let job_id = tx
        .enqueue(NewJob {
            kind: "downstream".into(),
            payload: serde_json::json!({}),
            run_at: None,
            priority: 0,
        })
        .await
        .unwrap();
    let snap = tx.commit().await.unwrap();
    assert!(snap.is_some(), "catalog op produces a snapshot id");

    // All four legs visible together after commit.
    let snaps = cp.snapshots(&t, PageReq::unbounded()).await.unwrap();
    assert!(!snaps.is_empty(), "snapshot recorded");
    let latest = cp.current_snapshot(&t).await.unwrap();
    assert_eq!(
        cp.files(&t, latest.id, PageReq::unbounded())
            .await
            .unwrap()
            .len(),
        1,
        "one file live"
    );
    assert!(
        !cp.events_for(&run, PageReq::unbounded())
            .await
            .unwrap()
            .is_empty(),
        "lineage event committed in same tx"
    );
    let dequeued = cp.dequeue(&["downstream".to_string()], "w1").await.unwrap();
    assert!(
        dequeued.is_some(),
        "enqueued job committed in same tx (dequeue-able)"
    );
    assert_eq!(
        dequeued.unwrap().id,
        job_id,
        "dequeued job has the id returned by Tx::enqueue"
    );

    // rollback leaves nothing
    let t2 = TableRef {
        schema: "main".into(),
        name: "rolled".into(),
    };
    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(
        &t2,
        &[ColumnSpec {
            name: "x".into(),
            ty: "long".into(),
            nullable: true,
        }],
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    assert!(
        cp.current_snapshot(&t2).await.is_err(),
        "rolled-back table absent"
    );
}

/// Contract for `Tx::replace_files` (overwrite). Append a file, then replace it: the
/// current snapshot lists ONLY the replacement (stats reflect the new file, not the
/// sum), and the prior snapshot still time-travels to the original file. `cp` must be
/// freshly empty.
pub async fn snapshot_replace_contract<C>(cp: &C)
where
    C: control_plane_core::TableControlPlane + control_plane_core::Catalog,
{
    use control_plane_core::{ColumnSpec, DataFile, FileFormat, PageReq, TableRef};
    let t = TableRef {
        schema: "main".into(),
        name: "replace_me".into(),
    };
    let file = |path: &str, rows: i64| DataFile {
        path: path.into(),
        path_is_relative: true,
        file_format: FileFormat::Parquet,
        record_count: rows,
        file_size_bytes: rows * 16,
        column_stats: vec![],
        parquet_footer_size: Some(10),
    };

    // create + append a.parquet (3 rows).
    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(
        &t,
        &[ColumnSpec {
            name: "id".into(),
            ty: "long".into(),
            nullable: false,
        }],
    )
    .await
    .unwrap();
    tx.append_files(&t, &[file("a.parquet", 3)]).await.unwrap();
    let s1 = tx
        .commit()
        .await
        .unwrap()
        .expect("append yields a snapshot");

    let at1 = cp.files(&t, s1, PageReq::unbounded()).await.unwrap();
    assert_eq!(at1.len(), 1, "one file live after append");
    assert_eq!(at1.items[0].path, "a.parquet");

    // replace with b.parquet (5 rows).
    let mut tx = cp.begin_table().await.unwrap();
    tx.replace_files(&t, &[file("b.parquet", 5)]).await.unwrap();
    let s2 = tx
        .commit()
        .await
        .unwrap()
        .expect("replace yields a snapshot");

    // current snapshot lists ONLY the replacement.
    let cur = cp.current_snapshot(&t).await.unwrap();
    assert_eq!(cur.id, s2, "replace advanced the current snapshot");
    let at2 = cp.files(&t, s2, PageReq::unbounded()).await.unwrap();
    assert_eq!(at2.len(), 1, "replace leaves exactly the new file live");
    assert_eq!(at2.items[0].path, "b.parquet");
    assert_eq!(
        at2.items[0].record_count, 5,
        "stats reflect the new file only"
    );

    // time travel: the prior snapshot still lists the original file.
    let back = cp.files(&t, s1, PageReq::unbounded()).await.unwrap();
    assert_eq!(
        back.len(),
        1,
        "prior snapshot retains its file (time travel)"
    );
    assert_eq!(back.items[0].path, "a.parquet");
}

/// Contract: staged writes replay in STAGING ORDER within one `Tx`. A
/// `replace_files` end-caps only what is live before it in the log, so a
/// replace staged BEFORE an append leaves the append's files live — postgres
/// `IcebergTx` semantics, which the memory fake must match. `cp` must be
/// freshly empty.
pub async fn snapshot_write_order_contract<C: control_plane_core::TableControlPlane>(cp: &C) {
    use control_plane_core::{ColumnSpec, DataFile, FileFormat, PageReq, TableRef};
    let t = TableRef {
        schema: "main".into(),
        name: "write_order".into(),
    };
    let file = |path: &str, rows: i64| DataFile {
        path: path.into(),
        path_is_relative: true,
        file_format: FileFormat::Parquet,
        record_count: rows,
        file_size_bytes: rows * 16,
        column_stats: vec![],
        parquet_footer_size: Some(10),
    };
    let cols = vec![ColumnSpec {
        name: "id".into(),
        ty: "long".into(),
        nullable: false,
    }];

    // Seed: create + append f0.
    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(&t, &cols).await.unwrap();
    tx.append_files(&t, &[file("f0.parquet", 1)]).await.unwrap();
    let s1 = tx.commit().await.unwrap().expect("seed snapshot");

    // One tx: REPLACE with r.parquet, THEN APPEND a.parquet.
    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(&t, &cols).await.unwrap(); // idempotent; IcebergTx resolves columns in-tx
    tx.replace_files(&t, &[file("r.parquet", 2)]).await.unwrap();
    tx.append_files(&t, &[file("a.parquet", 3)]).await.unwrap();
    let s2 = tx.commit().await.unwrap().expect("write snapshot");

    let mut live: Vec<String> = cp
        .catalog()
        .files(&t, s2, PageReq::unbounded())
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    live.sort();
    assert_eq!(
        live,
        vec!["a.parquet".to_string(), "r.parquet".to_string()],
        "replace-then-append: the append (staged AFTER the replace) stays live"
    );

    // f0 was live before the replace -> end-capped; time travel still sees it.
    let back: Vec<String> = cp
        .catalog()
        .files(&t, s1, PageReq::unbounded())
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.path)
        .collect();
    assert_eq!(
        back,
        vec!["f0.parquet".to_string()],
        "prior snapshot time-travels"
    );
}

/// Contract for `Tx::compact_files` (selective compaction). Append three files, then
/// compact two of them into one: the current snapshot lists the untouched file plus the
/// coalesced one (the two compacted files expired), the total record_count is preserved,
/// and the prior snapshot still time-travels to all three originals. `cp` must be freshly
/// empty.
pub async fn snapshot_compact_contract<C>(cp: &C)
where
    C: control_plane_core::TableControlPlane + control_plane_core::Catalog,
{
    use control_plane_core::{ColumnSpec, DataFile, FileFormat, PageReq, TableRef};
    let t = TableRef {
        schema: "main".into(),
        name: "compact_me".into(),
    };
    let file = |path: &str, rows: i64| DataFile {
        path: path.into(),
        path_is_relative: true,
        file_format: FileFormat::Parquet,
        record_count: rows,
        file_size_bytes: rows * 16,
        column_stats: vec![],
        parquet_footer_size: Some(10),
    };

    // create + append a(3) + b(5) + c(2) as three files.
    let mut tx = cp.begin_table().await.unwrap();
    tx.create_table(
        &t,
        &[ColumnSpec {
            name: "id".into(),
            ty: "long".into(),
            nullable: false,
        }],
    )
    .await
    .unwrap();
    tx.append_files(
        &t,
        &[
            file("a.parquet", 3),
            file("b.parquet", 5),
            file("c.parquet", 2),
        ],
    )
    .await
    .unwrap();
    let s1 = tx
        .commit()
        .await
        .unwrap()
        .expect("append yields a snapshot");

    let at1 = cp.files(&t, s1, PageReq::unbounded()).await.unwrap();
    assert_eq!(at1.len(), 3, "three files live after append");
    let total1: i64 = at1.items.iter().map(|f| f.record_count).sum();
    assert_eq!(total1, 10);

    // compact a + b into d(8); c untouched.
    let mut tx = cp.begin_table().await.unwrap();
    tx.compact_files(
        &t,
        &["a.parquet".into(), "b.parquet".into()],
        &[file("d.parquet", 8)],
    )
    .await
    .unwrap();
    let s2 = tx
        .commit()
        .await
        .unwrap()
        .expect("compact yields a snapshot");

    // current snapshot lists c + d only; record_count preserved.
    let cur = cp.current_snapshot(&t).await.unwrap();
    assert_eq!(cur.id, s2, "compact advanced the current snapshot");
    let at2 = cp.files(&t, s2, PageReq::unbounded()).await.unwrap();
    let mut paths: Vec<&str> = at2.items.iter().map(|f| f.path.as_str()).collect();
    paths.sort();
    assert_eq!(
        paths,
        vec!["c.parquet", "d.parquet"],
        "a,b expired; d added; c untouched"
    );
    let total2: i64 = at2.items.iter().map(|f| f.record_count).sum();
    assert_eq!(total2, 10, "compaction preserves the row set");

    // time travel: the prior snapshot still lists all three originals.
    let back = cp.files(&t, s1, PageReq::unbounded()).await.unwrap();
    let mut bpaths: Vec<&str> = back.items.iter().map(|f| f.path.as_str()).collect();
    bpaths.sort();
    assert_eq!(bpaths, vec!["a.parquet", "b.parquet", "c.parquet"]);
}

/// Contract: `define_type` emits a type↔table *binding edge* so a provenance walk
/// crosses the type↔table seam. The physical table is upstream of the type. The edge
/// is an ordinary `LineageEvent`, so the closure needs no changes. Run against every
/// adapter implementing `Ontology + Lineage`.
pub async fn type_table_binding_contract<CP: Ontology + Lineage>(cp: &CP) {
    let ds = |ns: &str, n: &str| DatasetRef {
        namespace: ns.to_string(),
        name: n.to_string(),
    };
    let set = |p: Page<DatasetRef>| p.into_iter().collect::<HashSet<_>>();
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let edge = |inp: DatasetRef, out: DatasetRef| LineageEvent {
        run_id: RunId(uuid::Uuid::new_v4()),
        event_type: EventType::Complete,
        event_time: ts,
        inputs: vec![inp],
        outputs: vec![out],
        payload: serde_json::json!({}),
    };
    let otype =
        |name: &str, schema: &str, table: &str| ObjectType::build(name, (schema, table)).done();

    // define type X bound to main.customers -> emits binding edge {customers -> type/X}
    cp.define_type(otype("Bnd_X", "main", "bnd_customers"))
        .await
        .unwrap();

    let table_ref = ds("loom", "main.bnd_customers");
    let type_x = ds("loom:type", "Bnd_X");
    let type_y = ds("loom:type", "Bnd_Y");
    let s3 = ds("s3://raw", "bnd_src");

    // ingest edge s3 -> loom/main.bnd_customers ; transform edge type/X -> type/Y
    cp.emit(edge(s3.clone(), table_ref.clone())).await.unwrap();
    cp.emit(edge(type_x.clone(), type_y.clone())).await.unwrap();

    // 1. crosses the seam: upstream(Y, depth=3) reaches X, the backing table, and s3.
    let up_y3 = set(cp.upstream(&type_y, 3, PageReq::unbounded()).await.unwrap());
    assert!(up_y3.contains(&type_x), "upstream(Y) reaches X");
    assert!(
        up_y3.contains(&table_ref),
        "upstream(Y) crosses the binding to the backing table"
    );
    assert!(
        up_y3.contains(&s3),
        "upstream(Y) reaches the table's ingest source"
    );
    // downstream(table, depth=2) reaches the type and its typed descendant.
    let down_t2 = set(cp
        .downstream(&table_ref, 2, PageReq::unbounded())
        .await
        .unwrap());
    assert!(
        down_t2.contains(&type_x),
        "downstream(table) reaches the type"
    );
    assert!(down_t2.contains(&type_y), "downstream(table) reaches Y");

    // 4. Direction: table is upstream of type; type is downstream of table (one hop).
    let up_x1 = set(cp.upstream(&type_x, 1, PageReq::unbounded()).await.unwrap());
    assert_eq!(
        up_x1,
        [table_ref.clone()].into_iter().collect(),
        "table is the sole one-hop upstream of the type"
    );
    let down_t1 = set(cp
        .downstream(&table_ref, 1, PageReq::unbounded())
        .await
        .unwrap());
    assert!(
        down_t1.contains(&type_x),
        "type is downstream of the table (one hop)"
    );

    // 5. Depth accounting: the seam costs one hop.
    let up_y1 = set(cp.upstream(&type_y, 1, PageReq::unbounded()).await.unwrap());
    assert_eq!(
        up_y1,
        [type_x.clone()].into_iter().collect(),
        "depth=1 reaches only X — the seam is not yet crossed"
    );
    let up_y2 = set(cp.upstream(&type_y, 2, PageReq::unbounded()).await.unwrap());
    assert!(
        up_y2.contains(&table_ref),
        "depth=2 crosses the seam to the backing table"
    );

    // 2. Idempotent re-define: re-defining X->same table adds no spurious upstream;
    //    the type stays single-sourced to exactly its backing table. (Row-level
    //    exactly-once is pinned by the postgres guard-count test in Task 3, since the
    //    read is set-deduplicated and cannot count duplicate identical edges.)
    cp.define_type(otype("Bnd_X", "main", "bnd_customers"))
        .await
        .unwrap();
    let up_x_redef = set(cp.upstream(&type_x, 1, PageReq::unbounded()).await.unwrap());
    assert_eq!(
        up_x_redef,
        [table_ref.clone()].into_iter().collect(),
        "redundant re-define leaves the type single-sourced to its table"
    );

    // 3. Rebind to a NEW table appends a second edge (append-only history); the old
    //    binding is retained.
    cp.define_type(otype("Bnd_X", "main", "bnd_customers_v2"))
        .await
        .unwrap();
    let table_ref_v2 = ds("loom", "main.bnd_customers_v2");
    let up_x_rebind = set(cp.upstream(&type_x, 1, PageReq::unbounded()).await.unwrap());
    assert!(
        up_x_rebind.contains(&table_ref),
        "rebind retains the original binding (append-only)"
    );
    assert!(
        up_x_rebind.contains(&table_ref_v2),
        "rebind adds the new backing table as an upstream"
    );
}

pub(crate) fn tref(schema: &str, name: &str) -> TableRef {
    TableRef {
        schema: schema.to_string(),
        name: name.to_string(),
    }
}

use control_plane_core::{BucketOffsets, StreamTables};

/// Contract for the per-`(table, bucket)` offset allocator. `cp` must be freshly
/// empty. Offsets start at 0, are gapless and monotonic per bucket, and buckets
/// and tables are independent sequences.
pub async fn bucket_offsets_contract<CP: BucketOffsets>(cp: &CP) {
    // a fresh (table, bucket) has high-water 0 and hands out 0 first
    assert_eq!(
        cp.peek_offset(1, 0).await.expect("peek"),
        0,
        "fresh high-water is 0"
    );
    assert_eq!(
        cp.allocate_offset(1, 0, 1).await.expect("alloc"),
        0,
        "first offset is 0"
    );
    assert_eq!(
        cp.allocate_offset(1, 0, 1).await.expect("alloc"),
        1,
        "offsets are contiguous"
    );
    assert_eq!(
        cp.peek_offset(1, 0).await.expect("peek"),
        2,
        "high-water advanced to 2"
    );
    // a batch allocation returns the first offset of the run and advances by count
    assert_eq!(
        cp.allocate_offset(1, 0, 3).await.expect("alloc"),
        2,
        "batch returns its first offset"
    );
    assert_eq!(
        cp.peek_offset(1, 0).await.expect("peek"),
        5,
        "high-water advanced by count"
    );
    assert_eq!(
        cp.allocate_offset(1, 0, 1).await.expect("alloc"),
        5,
        "next offset after the batch"
    );
    // buckets are independent
    assert_eq!(
        cp.allocate_offset(1, 1, 1).await.expect("alloc"),
        0,
        "bucket 1 has its own sequence"
    );
    // tables are independent
    assert_eq!(
        cp.allocate_offset(2, 0, 1).await.expect("alloc"),
        0,
        "table 2 has its own sequence"
    );
    // a non-positive count is rejected and does not advance the high-water
    assert!(
        cp.allocate_offset(9, 0, 0).await.is_err(),
        "count = 0 is rejected"
    );
    assert!(
        cp.allocate_offset(9, 0, -1).await.is_err(),
        "negative count is rejected"
    );
    assert_eq!(
        cp.peek_offset(9, 0).await.expect("peek"),
        0,
        "rejected allocations do not advance the high-water"
    );
}

/// Concurrency contract (run against a real database): N concurrent single-row
/// allocations on one bucket must yield a gapless `0..N` with no gaps or dups.
pub async fn bucket_offsets_concurrency_contract<CP>(cp: CP)
where
    CP: BucketOffsets + Clone + Send + Sync + 'static,
{
    const N: i64 = 64;
    let mut handles = Vec::new();
    for _ in 0..N {
        let cp = cp.clone();
        handles.push(tokio::spawn(async move {
            cp.allocate_offset(7, 0, 1).await.expect("alloc")
        }));
    }
    let mut got = Vec::new();
    for h in handles {
        got.push(h.await.expect("join"));
    }
    got.sort_unstable();
    let want: Vec<i64> = (0..N).collect();
    assert_eq!(
        got, want,
        "N concurrent allocations yield a gapless 0..N with no dups"
    );
    assert_eq!(
        cp.peek_offset(7, 0).await.expect("peek"),
        N,
        "high-water equals N"
    );
}

/// Contract for the StreamTables mode registry. `cp` must be freshly empty.
pub async fn stream_tables_contract<CP: StreamTables>(cp: &CP) {
    assert_eq!(
        cp.stream_bucket_count(1).await.expect("q"),
        None,
        "unknown table is not a stream"
    );
    cp.declare_stream(1, 4).await.expect("declare");
    assert_eq!(
        cp.stream_bucket_count(1).await.expect("q"),
        Some(4),
        "declared bucket count is recorded"
    );
    // idempotent: redeclaring is a no-op, first bucket_count stands (immutable)
    cp.declare_stream(1, 4).await.expect("idempotent redeclare");
    cp.declare_stream(1, 8)
        .await
        .expect("redeclare with different count is ignored, not error");
    assert_eq!(
        cp.stream_bucket_count(1).await.expect("q"),
        Some(4),
        "bucket count is immutable — first declaration wins"
    );
    // tables are independent
    assert_eq!(
        cp.stream_bucket_count(2).await.expect("q"),
        None,
        "other tables unaffected"
    );
    // CDC declaration: kind='cdc', bucket_key recorded, idempotent first-wins.
    cp.declare_cdc(2, 4, "id", control_plane_core::MergeEngine::LastRow)
        .await
        .expect("declare cdc");
    let meta = cp.stream_meta(2).await.expect("meta").expect("declared");
    assert_eq!(meta.bucket_count, 4);
    assert_eq!(meta.kind, control_plane_core::StreamKind::Cdc);
    assert_eq!(meta.bucket_key.as_deref(), Some("id"));
    assert_eq!(
        meta.merge_engine,
        control_plane_core::MergeEngine::LastRow,
        "default merge engine is LastRow"
    );
    cp.declare_cdc(2, 8, "other", control_plane_core::MergeEngine::LastRow)
        .await
        .expect("idempotent redeclare no-ops");
    let meta2 = cp.stream_meta(2).await.expect("meta").expect("declared");
    assert_eq!(meta2.bucket_count, 4, "first declaration's fields stand");
    assert_eq!(meta2.bucket_key.as_deref(), Some("id"));
    // merge_engine round-trips a non-default engine on a fresh table, and a
    // redeclare with a different engine is first-wins (idempotent no-op).
    cp.declare_cdc(3, 2, "id", control_plane_core::MergeEngine::FirstRow)
        .await
        .expect("declare cdc first_row");
    let me = cp.stream_meta(3).await.expect("meta").expect("declared");
    assert_eq!(me.merge_engine, control_plane_core::MergeEngine::FirstRow);
    cp.declare_cdc(3, 2, "id", control_plane_core::MergeEngine::Versioned)
        .await
        .expect("idempotent redeclare no-ops");
    assert_eq!(
        cp.stream_meta(3)
            .await
            .expect("meta")
            .expect("declared")
            .merge_engine,
        control_plane_core::MergeEngine::FirstRow,
        "first declaration's engine stands"
    );
    // changelog_table_id is null until explicitly set, then round-trips.
    let m = cp.stream_meta(2).await.expect("meta").expect("row");
    assert_eq!(
        m.changelog_table_id, None,
        "changelog pointer null until set"
    );
    cp.set_changelog_table_id(2, 4242)
        .await
        .expect("set changelog id");
    let m = cp.stream_meta(2).await.expect("meta").expect("row");
    assert_eq!(
        m.changelog_table_id,
        Some(4242),
        "changelog pointer round-trips"
    );
    // A log table reports kind=Log with no bucket_key.
    let log_meta = cp.stream_meta(1).await.expect("meta").expect("declared");
    assert_eq!(log_meta.kind, control_plane_core::StreamKind::Log);
    assert_eq!(log_meta.bucket_key, None);
    assert_eq!(
        log_meta.changelog_table_id, None,
        "log table has no changelog pointer"
    );
    assert_eq!(
        log_meta.merge_engine,
        control_plane_core::MergeEngine::LastRow,
        "log table carries the default LastRow engine (unused but present)"
    );
    // Unknown table → None.
    assert!(cp.stream_meta(999).await.expect("meta").is_none());
}

/// Contract for the MvWatermarks concern: absent reads empty; from=0 inserts;
/// CAS advances; a stale `from` is Conflict and leaves the row untouched; keys
/// (mv, source_table_id, bucket) are independent.
pub async fn mv_watermarks_contract(
    cp: &(impl control_plane_core::MvWatermarks + control_plane_core::Transforms + Sync),
) {
    use control_plane_core::{
        ControlPlaneError, TableRef, TransformBody, TransformDef, TransformName, WatermarkAdvance,
    };
    // #627: the CAS now refuses an advance whose key is not named by a live micro-batch def, so
    // every key this contract advances must first be registered. DRY the four defs behind a helper.
    async fn seed_mv(cp: &(impl control_plane_core::Transforms + Sync), out: &str) {
        let (schema, name) = out.split_once('.').expect("qualified output name");
        cp.define_transform(TransformDef {
            name: TransformName(format!("def_{schema}_{name}")),
            body: TransformBody::MicroBatch {
                source: TableRef {
                    schema: "src".into(),
                    name: format!("in_{name}"),
                },
                output: TableRef {
                    schema: schema.into(),
                    name: name.into(),
                },
                buckets: 8,
                sql: "select * from mv_delta".into(),
            },
            schedule: None,
            on_input_commit: false,
        })
        .await
        .expect("seed mv def");
    }
    for out in [
        "s.out",
        "s.other",
        "main.cas_relax_out",
        "main.degenerate_out",
    ] {
        seed_mv(cp, out).await;
    }
    // Absent: empty map.
    let wm = cp.mv_watermarks("s.out", 1).await.expect("read");
    assert!(wm.is_empty(), "no rows yet");
    // from=0 inserts.
    cp.advance_mv_watermark(
        "s.out",
        1,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 5,
        }],
    )
    .await
    .expect("bootstrap advance");
    assert_eq!(
        cp.mv_watermarks("s.out", 1).await.expect("read").get(&0),
        Some(&5)
    );
    // CAS advance.
    cp.advance_mv_watermark(
        "s.out",
        1,
        &[WatermarkAdvance {
            bucket: 0,
            from: 5,
            to: 9,
        }],
    )
    .await
    .expect("cas advance");
    // Stale from: Conflict, value untouched.
    let stale = cp
        .advance_mv_watermark(
            "s.out",
            1,
            &[WatermarkAdvance {
                bucket: 0,
                from: 5,
                to: 12,
            }],
        )
        .await;
    assert!(
        matches!(stale, Err(ControlPlaneError::Conflict(_))),
        "stale CAS conflicts"
    );
    assert_eq!(
        cp.mv_watermarks("s.out", 1).await.expect("read").get(&0),
        Some(&9)
    );
    // A from>0 advance on an ABSENT bucket is also a Conflict (never a skip-insert).
    let absent = cp
        .advance_mv_watermark(
            "s.out",
            1,
            &[WatermarkAdvance {
                bucket: 3,
                from: 4,
                to: 6,
            }],
        )
        .await;
    assert!(
        matches!(absent, Err(ControlPlaneError::Conflict(_))),
        "absent row + from>0 conflicts"
    );
    // A from=0 advance on an ALREADY-ADVANCED (non-zero) row is a Conflict, not a
    // clobber back to `to` — the bootstrap-insert path must never overwrite live
    // progress (bucket 0 is at 9 here).
    let reboot = cp
        .advance_mv_watermark(
            "s.out",
            1,
            &[WatermarkAdvance {
                bucket: 0,
                from: 0,
                to: 3,
            }],
        )
        .await;
    assert!(
        matches!(reboot, Err(ControlPlaneError::Conflict(_))),
        "from=0 on a non-zero row conflicts, never clobbers"
    );
    assert_eq!(
        cp.mv_watermarks("s.out", 1).await.expect("read").get(&0),
        Some(&9),
        "value untouched after rejected from=0"
    );
    // Independence: other mv key / source table / bucket unaffected.
    cp.advance_mv_watermark(
        "s.other",
        1,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 2,
        }],
    )
    .await
    .expect("other mv");
    cp.advance_mv_watermark(
        "s.out",
        2,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 3,
        }],
    )
    .await
    .expect("other source");
    cp.advance_mv_watermark(
        "s.out",
        1,
        &[WatermarkAdvance {
            bucket: 1,
            from: 0,
            to: 7,
        }],
    )
    .await
    .expect("other bucket");
    let wm = cp.mv_watermarks("s.out", 1).await.expect("read");
    assert_eq!(wm.get(&0), Some(&9));
    assert_eq!(wm.get(&1), Some(&7));

    // --- a watermark BELOW the delta's observed minimum still advances
    // (iss-mv-register-below-reclaimed-floor). `define_transform` bootstraps a new MV to its
    // source's earliest surviving offset ROUNDED DOWN — a file spanning buckets yields only a
    // cross-bucket bound — so a bucket's row can legitimately sit below the first offset that
    // actually survives in it. The CAS must accept that (`next_offset <= from`) or the MV can
    // never make its first commit. Exactly-once is unaffected: the advance is still monotone,
    // and a stale re-advance is still refused (asserted below). ---
    let cas_mv = "main.cas_relax_out";
    let cas_tid = 9100;
    cp.advance_mv_watermark(
        cas_mv,
        cas_tid,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 1,
        }],
    )
    .await
    .unwrap(); // creates the row at next_offset = 1

    // The delta's observed minimum is 7 — offsets 1..7 do not survive. The row sits at 1.
    cp.advance_mv_watermark(
        cas_mv,
        cas_tid,
        &[WatermarkAdvance {
            bucket: 0,
            from: 7,
            to: 12,
        }],
    )
    .await
    .expect("a watermark BELOW the delta's observed minimum must still advance");
    assert_eq!(
        cp.mv_watermarks(cas_mv, cas_tid).await.unwrap().get(&0),
        Some(&12),
        "the undershooting watermark advanced to the delta's upper bound"
    );

    // Exactly-once still holds: replaying the SAME advance is refused, because 12 <= 7 is false.
    assert!(
        matches!(
            cp.advance_mv_watermark(
                cas_mv,
                cas_tid,
                &[WatermarkAdvance {
                    bucket: 0,
                    from: 7,
                    to: 12,
                }],
            )
            .await,
            Err(ControlPlaneError::Conflict(_))
        ),
        "a replayed advance is still a Conflict — relaxing to `<=` did not weaken exactly-once"
    );

    // --- monotonicity is STRUCTURAL, not a caller contract. `to > from` is produced by the
    // worker's `framing_bounds`, but the backends must not TRUST it: a garbled/hostile advance
    // that does not strictly move forward must be refused by the mechanism itself, or it would
    // REWIND (or freeze) the watermark inside the output-commit transaction and every later run
    // would re-read and re-append the offsets in between (a double-write — exactly-once broken).
    //
    // Such an advance is MALFORMED, not a concurrency conflict, so it is `Validation`, not
    // `Conflict`. The distinction is operational: `Conflict` means "a concurrent run beat me —
    // roll back, the next run covers this delta", whereas a malformed advance is deterministic
    // and fails identically on every retry. Both backends reject `to <= from` up front, before
    // either CAS branch is chosen — which is also what makes `from == 0 => to >= 1` structural.
    //
    // The row is at 12 here; `{from: 900, to: 5}` satisfies `next_offset <= from` and would have
    // moved the watermark BACK to 5 under a caller-trusting CAS. ---
    assert!(
        matches!(
            cp.advance_mv_watermark(
                cas_mv,
                cas_tid,
                &[WatermarkAdvance {
                    bucket: 0,
                    from: 900,
                    to: 5,
                }],
            )
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "a non-monotone advance (to below from) is malformed: Validation, never a rewind"
    );
    assert_eq!(
        cp.mv_watermarks(cas_mv, cas_tid).await.unwrap().get(&0),
        Some(&12),
        "the refused non-monotone advance left the watermark untouched"
    );

    // A ZERO-WIDTH advance (`to == from`) makes no forward progress and is refused the same way.
    // Against the row at 12 this is the `from > 0` branch's degenerate case: accepting it would
    // commit the MV's output while leaving the watermark where it was, so the next run re-reads
    // and re-appends the same delta.
    assert!(
        matches!(
            cp.advance_mv_watermark(
                cas_mv,
                cas_tid,
                &[WatermarkAdvance {
                    bucket: 0,
                    from: 12,
                    to: 12,
                }],
            )
            .await,
            Err(ControlPlaneError::Validation(_))
        ),
        "a zero-width advance is malformed (Validation), not a Conflict"
    );
    assert_eq!(
        cp.mv_watermarks(cas_mv, cas_tid).await.unwrap().get(&0),
        Some(&12),
        "the refused zero-width advance left the watermark untouched"
    );

    // --- the same, through the `from == 0` (bootstrap-insert) branch, which used to trust its
    // caller outright. On an ABSENT row both backends once ACCEPTED `{from: 0, to: 0}` — planting
    // a degenerate row that records no progress — and memory accepted `{from: 0, to: -1}` too (in
    // postgres that one merely tripped the table's `next_offset >= 0` CHECK, i.e. a Backend error
    // rather than a clean refusal). Neither may plant a row now.
    //
    // A row physically AT 0 is the sharper case (postgres accepted an advance from 0 to 0 against
    // it, freezing the watermark while the output committed — exactly-once broken). It is
    // postgres-only reachable — `mv_bootstrap` inserts it, memory has no bootstrap and an absent
    // row already READS as 0 — so `postgres/tests/mv_watermarks.rs` pins it on a physical row. ---
    let deg_mv = "main.degenerate_out";
    let deg_tid = 9200;
    for to in [0_i64, -1] {
        let r = cp
            .advance_mv_watermark(
                deg_mv,
                deg_tid,
                &[WatermarkAdvance {
                    bucket: 0,
                    from: 0,
                    to,
                }],
            )
            .await;
        assert!(
            matches!(r, Err(ControlPlaneError::Validation(_))),
            "a from=0 advance to {to} makes no forward progress: Validation; got {r:?}"
        );
        assert!(
            !cp.mv_watermarks(deg_mv, deg_tid)
                .await
                .unwrap()
                .contains_key(&0),
            "the refused advance (to = {to}) planted no degenerate row"
        );
    }
    // A genuine bootstrap through the same branch still works.
    cp.advance_mv_watermark(
        deg_mv,
        deg_tid,
        &[WatermarkAdvance {
            bucket: 0,
            from: 0,
            to: 1,
        }],
    )
    .await
    .expect("a strictly-forward bootstrap advance is still accepted");
    assert_eq!(
        cp.mv_watermarks(deg_mv, deg_tid).await.unwrap().get(&0),
        Some(&1)
    );
}
