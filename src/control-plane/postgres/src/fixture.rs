#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::let_underscore_must_use,
    clippy::unused_result_ok,
    clippy::map_err_ignore,
    clippy::unreachable,
    reason = "postgres test-fixture harness, not a production query path — see CLAUDE.md"
)]
//! Hermetic Postgres test fixture.
//!
//! Boots an ephemeral cluster from a buck2-provided server binary (located via
//! the `POSTGRES_BIN_DIR` env var, which the `rust_test` rule sets from the
//! `postgres-bin` http_archive) — one cluster per test process, listening on a
//! unix socket in a tempdir, torn down on `Drop`. No Docker, no external
//! database. `fresh_control_plane` hands back a [`PgControlPlane`] bound to a
//! brand-new database for each test.
//!
//! This is test-support that happens to live in the library so other crates'
//! integration tests can reuse it; it is not for production use.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection, Executor, PgConnection};
use tempfile::TempDir;

use crate::PgControlPlane;

// --- Iceberg seeder imports (used by `IcebergWriter` below) ---
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use iceberg::io::LocalFsStorageFactory;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::{Catalog, CatalogBuilder as _, NamespaceIdent, TableCreation, TableIdent};
use sqlx::PgPool;

use crate::iceberg_sql_catalog::{
    SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE, SqlCatalog, SqlCatalogBuilder,
};

static DB_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Bounds the number of concurrently-alive fixture Postgres clusters across all
/// test processes/threads. `slots` marker files live under `dir`; an acquired
/// slot is an exclusive `flock` held for the cluster's lifetime. Test-support.
///
/// A full `buck2 test //src/...` sweep otherwise boots every `loom_fixture_test`
/// target's cluster in one window (dozens of live `postgres` processes, each
/// reserving SysV semaphore sets) and blows past the kernel's `SEMMNI` limit, so
/// `initdb` fails en masse (`iss-fixture-boot-contention`). Capping live clusters
/// keeps total semaphore sets far under the limit.
pub struct BootThrottle {
    dir: PathBuf,
    slots: usize,
}

/// An acquired boot slot. The `flock` is released when this `File` drops (or the
/// process exits), freeing the slot for another cluster.
pub struct SlotGuard {
    _file: File,
}

impl BootThrottle {
    /// Create a throttle of `slots` (min 1) marker files under `dir`.
    pub fn new(dir: PathBuf, slots: usize) -> Self {
        std::fs::create_dir_all(&dir).expect("create fixture slot dir");
        Self {
            dir,
            slots: slots.max(1),
        }
    }

    /// Block until a slot is free, then return a guard holding it. Polls each of
    /// the `K` marker files with a non-blocking exclusive `flock`; sleeps briefly
    /// when all are busy. Panics after a generous deadline (test-only) so a wedged
    /// suite fails loudly instead of hanging forever.
    ///
    /// Each attempt opens its **own** fd (own open file description), so two
    /// threads of the same process contend correctly — `flock` via distinct fds
    /// conflicts even within one process. Marker files are never deleted (empty,
    /// reused across runs), which avoids a create/unlink race.
    pub fn acquire(&self) -> SlotGuard {
        // Under `PgFixture::shared()` a slot is held for a whole test binary's
        // lifetime, so ninth-and-later concurrent binaries legitimately wait
        // for a binary to finish, not just for a boot; 300s stays a backstop
        // against a wedged holder, not a scheduler.
        let deadline = Instant::now() + Duration::from_secs(300);
        loop {
            for i in 0..self.slots {
                let path = self.dir.join(format!("slot-{i}"));
                let file = OpenOptions::new()
                    .create(true)
                    .write(true)
                    // The marker file is only a lock target — never written to,
                    // never truncated (it stays empty and is reused across runs).
                    .truncate(false)
                    .open(&path)
                    .expect("open fixture slot file");
                match file.try_lock() {
                    Ok(()) => return SlotGuard { _file: file },
                    Err(TryLockError::WouldBlock) => continue, // taken — try next slot
                    Err(TryLockError::Error(e)) => panic!("flock slot {i}: {e}"),
                }
            }
            if Instant::now() >= deadline {
                panic!(
                    "could not acquire a pg fixture boot slot within 300s \
                     (LOOM_PG_FIXTURE_SLOTS too low, or slots leaked?)"
                );
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
}

static THROTTLE: OnceLock<BootThrottle> = OnceLock::new();

/// The process-global fixture-boot throttle. `K` slots come from
/// `LOOM_PG_FIXTURE_SLOTS` (default 8); the slot dir from
/// `LOOM_PG_FIXTURE_SLOT_DIR` (default the fixed `/tmp/loom-pg-fixture-slots`, so
/// all test processes on the host share the same `K` slots — keying off a
/// per-action `$TMPDIR` would un-throttle the cross-target axis).
fn boot_throttle() -> &'static BootThrottle {
    THROTTLE.get_or_init(|| {
        let slots = std::env::var("LOOM_PG_FIXTURE_SLOTS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(8);
        let dir = std::env::var_os("LOOM_PG_FIXTURE_SLOT_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/tmp/loom-pg-fixture-slots"));
        BootThrottle::new(dir, slots)
    })
}

static SHARED: OnceLock<PgFixture> = OnceLock::new();
static SHARED_PID: AtomicI32 = AtomicI32::new(0);
static SHARED_DIRS: OnceLock<[PathBuf; 2]> = OnceLock::new();

/// Reap the shared cluster on NORMAL process exit: libtest terminates via
/// `process::exit`, which skips static destructors but runs atexit handlers.
/// Abnormal exits (SIGKILL, e.g. a buck2 test timeout) are covered by the
/// server's PDEATHSIG instead.
extern "C" fn reap_shared_cluster() {
    let pid = SHARED_PID.load(Ordering::SeqCst);
    if pid > 0 {
        // SAFETY: pid is our own child's, recorded at spawn; signalling one's
        // own child is sound, and SIGKILL cannot be mis-handled by the target.
        unsafe {
            libc::kill(pid, libc::SIGKILL);
        }
        let mut status: libc::c_int = 0;
        // SAFETY: waitpid on our own child reaps the zombie created above;
        // the status pointer is a valid local.
        unsafe {
            libc::waitpid(pid, &raw mut status, 0);
        }
    }
    if let Some(dirs) = SHARED_DIRS.get() {
        for d in dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

/// A running ephemeral Postgres cluster. Killed and cleaned up on drop.
pub struct PgFixture {
    // Dropped last; keeps the data/socket dirs alive while the server runs.
    data_dir: TempDir,
    socket_dir: TempDir,
    server: Child,
    bin: PathBuf,
    ld_library_path: String,
    // Declared last so it drops AFTER the server is killed/reaped (Drop runs
    // fields in declaration order): the cluster's semaphores are freed before the
    // boot-slot lock is released, so the next waiter only proceeds once this
    // cluster is truly gone.
    _slot: SlotGuard,
}

/// Build a `Command` for a pg binary, applying the shared-library search path so
/// the binaries find the dist libs and the bundled libxml2.
fn pg_command(program: PathBuf, ld_library_path: &str) -> Command {
    let mut cmd = Command::new(program);
    if !ld_library_path.is_empty() {
        cmd.env("LD_LIBRARY_PATH", ld_library_path);
    }
    cmd
}

/// Spawn the `postgres` server process against an already-`initdb`'d data dir,
/// listening on `socket_dir`. Shared by the initial boot (`start_with`) and
/// [`PgFixture::resume`] after a [`PgFixture::stop`]. When `pdeathsig` is true,
/// the server process is armed to SIGKILL itself when the spawning thread dies
/// — only sound from `shared()`'s dedicated process-lifetime thread, never a
/// per-test tokio worker (prctl(2): PDEATHSIG fires on spawning-THREAD death).
fn spawn_server(
    bin: &std::path::Path,
    ld_library_path: &str,
    data_dir: &std::path::Path,
    socket_dir: &std::path::Path,
    pdeathsig: bool,
) -> Child {
    let mut server_cmd = pg_command(bin.join("postgres"), ld_library_path);
    server_cmd
        .arg("-D")
        .arg(data_dir)
        .arg("-k")
        .arg(socket_dir)
        // unix socket only (no TCP), and disable durability for test speed.
        .args(["-c", "listen_addresses="])
        .args(["-c", "fsync=off"])
        .args(["-c", "full_page_writes=off"])
        // Keep dynamic shared memory OFF the host's tiny /dev/shm tmpfs. The
        // default `posix` type allocates DSM segments as /dev/shm/PostgreSQL.*;
        // because teardown SIGKILLs the server (see `Drop`), postgres never runs
        // its shutdown cleanup, so those segments leak permanently. Under the
        // boot throttle's up-to-K concurrent clusters they accumulate across runs
        // and exhaust /dev/shm, starving later fixtures (the `iceberg-s3-roundtrip`
        // flake). `mmap` places DSM in $PGDATA/pg_dynshmem/ — inside the per-cluster
        // data tempdir, which self-cleans on Drop and lives on disk, not the tmpfs.
        .args(["-c", "dynamic_shared_memory_type=mmap"])
        // One cluster now serves a whole test binary's concurrently-running
        // tests (PgFixture::shared): N libtest threads × ~15 pooled conns
        // exceeds the default 100. Live clusters stay throttle-bounded, so
        // the SysV-semaphore cost is a bounded per-cluster 2x, not a
        // cluster-count increase.
        .args(["-c", "max_connections=200"]);
    if pdeathsig {
        use std::os::unix::process::CommandExt;
        // Defined outside the unsafe block below so each block holds
        // exactly one unsafe op with its own SAFETY comment
        // (multiple_unsafe_ops_per_block; an unsafe block lexically
        // extends into nested closures, tripping unused_unsafe otherwise).
        let arm_pdeathsig = || {
            // SAFETY: prctl(PR_SET_PDEATHSIG) is async-signal-safe;
            // arms the kernel to SIGKILL this child when the thread
            // that spawned it dies (which, for shared(), is the
            // process-lifetime pg-fixture-shared thread).
            let rc = unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) };
            if rc == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        };
        // SAFETY: pre_exec runs in the forked child before exec; the
        // closure performs no allocation and takes no locks.
        unsafe {
            server_cmd.pre_exec(arm_pdeathsig);
        }
    }
    server_cmd.spawn().expect("spawn postgres")
}

impl PgFixture {
    /// Boot an ephemeral cluster on a unix socket. Requires `POSTGRES_BIN_DIR` to
    /// point at the server's `bin/` directory; honours `POSTGRES_LD_LIBRARY_PATH`
    /// for the spawned binaries' shared-library search path (the dist libs + the
    /// bundled libxml2). Panics on failure — test-only.
    pub fn start() -> Self {
        Self::start_with(false)
    }

    /// The process-wide shared cluster. Prefer this over `start()`: isolation
    /// is database-level via [`fresh_db`](Self::fresh_db), and one cluster per
    /// test process cuts whole-suite boots ~3x while holding a single
    /// boot-throttle slot (for the process lifetime — strictly fewer live
    /// clusters than per-test fixtures). Use `start()` only for cluster-level
    /// isolation.
    ///
    /// Lifecycle: never dropped. Reaped on normal exit by an atexit handler
    /// (libtest exits via `process::exit`, skipping static drops) and on
    /// abnormal exit by PDEATHSIG — which fires on SPAWNING-THREAD death
    /// (prctl(2)), so the boot happens on a dedicated thread parked for the
    /// process lifetime, never a per-test tokio worker.
    ///
    /// Shared-cluster semantics: advisory locks are per-DATABASE in Postgres
    /// (the lock tag includes the database OID), so `fresh_db` isolation covers
    /// them; `pg_notify` channels are per-database and stay isolated too.
    pub fn shared() -> &'static PgFixture {
        SHARED.get_or_init(|| {
            let (tx, rx) = std::sync::mpsc::sync_channel(0);
            std::thread::Builder::new()
                .name("pg-fixture-shared".into())
                .spawn(move || {
                    let fx = PgFixture::start_with(true);
                    tx.send(fx).expect("deliver shared fixture");
                    // Keep this thread alive for the process lifetime: it is
                    // the PDEATHSIG anchor. park() can wake spuriously — loop.
                    #[expect(
                        clippy::infinite_loop,
                        reason = "deliberate: this thread is the PDEATHSIG anchor and must \
                                  live until process death"
                    )]
                    loop {
                        std::thread::park();
                    }
                })
                .expect("spawn pg-fixture-shared thread");
            let fx = rx.recv().expect("receive shared fixture");
            SHARED_PID.store(
                i32::try_from(fx.server.id()).expect("pid fits i32"),
                Ordering::SeqCst,
            );
            let _ = SHARED_DIRS.set([
                fx.data_dir.path().to_path_buf(),
                fx.socket_dir.path().to_path_buf(),
            ]);
            // SAFETY: registers an extern "C" fn; the handler only reads
            // statics initialized above and syscalls on our own child.
            unsafe {
                libc::atexit(reap_shared_cluster);
            }
            fx
        })
    }

    /// Shared boot seam for [`start`](Self::start) and [`shared`](Self::shared).
    /// When `pdeathsig` is true, the **server** process (not initdb/pg_isready,
    /// which run to completion) is armed to SIGKILL itself when the spawning
    /// thread dies — only sound from `shared()`'s dedicated process-lifetime
    /// thread, never a per-test tokio worker (prctl(2): PDEATHSIG fires on
    /// spawning-THREAD death).
    fn start_with(pdeathsig: bool) -> Self {
        let start = Instant::now();
        // Gate before initdb: bounds the number of live fixture clusters so the
        // whole-suite boot doesn't exhaust kernel SysV-semaphore resources
        // (`iss-fixture-boot-contention`). Held for the cluster's lifetime.
        let _slot = boot_throttle().acquire();
        let bin = PathBuf::from(
            std::env::var("POSTGRES_BIN_DIR")
                .expect("POSTGRES_BIN_DIR must point at the postgres bin/ directory"),
        );
        let ld_library_path = std::env::var("POSTGRES_LD_LIBRARY_PATH").unwrap_or_default();
        let data_dir = tempfile::tempdir().expect("create data tempdir");
        let socket_dir = tempfile::tempdir().expect("create socket tempdir");

        let initdb_ok = pg_command(bin.join("initdb"), &ld_library_path)
            .arg("-D")
            .arg(data_dir.path())
            .args([
                "--no-locale",
                "--encoding=UTF8",
                "-A",
                "trust",
                "-U",
                "postgres",
            ])
            .status()
            .expect("run initdb")
            .success();
        assert!(initdb_ok, "initdb failed");

        let server = spawn_server(
            &bin,
            &ld_library_path,
            data_dir.path(),
            socket_dir.path(),
            pdeathsig,
        );

        let fixture = Self {
            data_dir,
            socket_dir,
            server,
            bin,
            ld_library_path,
            _slot,
        };
        fixture.wait_ready();
        tracing::debug!("PgFixture: cluster booted");
        if std::env::var("LOOM_FIXTURE_TIMING").is_ok() {
            let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
            tracing::info!(elapsed_ms, "PgFixture boot timing");
        }
        fixture
    }

    fn wait_ready(&self) {
        // pg_isready against the socket dir; poll up to ~15s.
        for _ in 0..300 {
            let ready = pg_command(self.bin.join("pg_isready"), &self.ld_library_path)
                .arg("-h")
                .arg(self.socket_dir.path())
                .args(["-U", "postgres", "-q"])
                .status()
                .map(|s| s.success())
                .unwrap_or(false);
            if ready {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("postgres did not become ready within ~15s");
    }

    fn opts(&self, db: &str) -> PgConnectOptions {
        // libpq/sqlx treat the socket dir as the host for a unix connection.
        PgConnectOptions::new()
            .socket(self.socket_dir.path())
            .username("postgres")
            .database(db)
    }

    /// The unix-socket directory the server listens on (for clients that build
    /// their own connection string, e.g. the Iceberg SQL catalog).
    pub fn socket_path(&self) -> &std::path::Path {
        self.socket_dir.path()
    }

    /// A libpq/sqlx connection URI for `db` over the fixture's unix socket — for
    /// clients that take a DSN string (e.g. the vendored Iceberg SQL catalog).
    pub fn pg_dsn(&self, db: &str) -> String {
        format!(
            "postgres://postgres@localhost/{db}?host={}",
            self.socket_dir.path().display()
        )
    }

    /// A fresh sqlx pool for an existing fixture database — for the read side of a
    /// test that also drives the vendored catalog over the same db via `pg_dsn`.
    pub async fn pool_for(&self, db: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(5)
            .connect_with(self.opts(db))
            .await
            .expect("connect pool_for")
    }

    /// Create a fresh database (migrated) and return a `PgControlPlane` bound to it
    /// together with the database name, so test-support writers can target the same db.
    pub async fn fresh_db(&self) -> (PgControlPlane, String) {
        let start = Instant::now();
        let n = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
        let db = format!("loom_test_{}_{}", std::process::id(), n);

        let mut admin = PgConnection::connect_with(&self.opts("postgres"))
            .await
            .expect("connect to admin database");
        admin
            .execute(AssertSqlSafe(format!("create database {db}")))
            .await
            .expect("create database");
        admin.close().await.ok();

        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect_with(self.opts(&db))
            .await
            .expect("connect pool to fresh database");
        crate::run_embedded_migrations(&pool)
            .await
            .expect("run migrations");

        tracing::debug!(db = %db, "fresh_db: created database and applied migrations");
        if std::env::var("LOOM_FIXTURE_TIMING").is_ok() {
            let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
            tracing::info!(db = %db, elapsed_ms, "fresh_db timing");
        }

        (
            crate::PgControlPlane::new(pool, std::time::Duration::from_millis(300)),
            db,
        )
    }

    /// Create a fresh, empty database and return a `PgControlPlane` connected to
    /// it. Isolated per call, so each test gets a clean slate.
    pub async fn fresh_control_plane(&self) -> PgControlPlane {
        self.fresh_db().await.0
    }

    /// Take the cluster down mid-test: sends `SIGINT` ("fast shutdown" — rolls
    /// back in-flight transactions, checkpoints, and removes `postmaster.pid`
    /// and the socket file) to the server child and reaps it. `SIGKILL` would
    /// leave the cluster needing crash recovery on the next start; `SIGTERM`
    /// ("smart shutdown") would wait for existing clients to disconnect, which
    /// would block forever against a live pool. Pair with [`resume`](Self::resume).
    ///
    /// Valid only on a [`start`](Self::start) fixture: [`shared`](Self::shared)
    /// hands out `&'static PgFixture`, so `&mut self` methods are unreachable
    /// on it by construction — no runtime guard needed.
    ///
    /// **NOT idempotent — always pair it with [`resume`](Self::resume).** The
    /// `wait()` below reaps the child, which frees its PID back to the kernel,
    /// so a second `stop()` with no intervening `resume()` would `kill` a PID
    /// this fixture no longer owns (and which the kernel may have recycled onto
    /// an unrelated process) and then panic on the resulting `ESRCH`. No caller
    /// does this today, and the cure is to keep it that way rather than to track
    /// state: a `stopped` flag would silently swallow the double-stop, which in
    /// a test fixture is a bug worth surfacing, not hiding.
    pub fn stop(&mut self) {
        let pid = self.server.id();
        // SAFETY: pid is our own child's; signalling one's own child with
        // SIGINT (a normal, handled signal) is sound.
        let rc = unsafe { libc::kill(i32::try_from(pid).expect("pid fits i32"), libc::SIGINT) };
        if rc == -1 {
            panic!(
                "kill(SIGINT) on postgres pid {pid} failed: {}",
                std::io::Error::last_os_error()
            );
        }
        let _ = self.server.wait();
    }

    /// Bring a [`stop`](Self::stop)ped cluster back: respawns the server
    /// against the same data + socket dirs and blocks until `pg_isready`
    /// succeeds.
    ///
    /// Valid only on a [`start`](Self::start) fixture: [`shared`](Self::shared)
    /// hands out `&'static PgFixture`, so `&mut self` methods are unreachable
    /// on it by construction — no runtime guard needed.
    pub fn resume(&mut self) {
        self.server = spawn_server(
            &self.bin,
            &self.ld_library_path,
            self.data_dir.path(),
            self.socket_dir.path(),
            false,
        );
        self.wait_ready();
    }
}

impl Drop for PgFixture {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
        // TempDirs remove themselves on drop.
    }
}

/// Test-only seeder for the Iceberg path. Creates real, spec-compliant Iceberg tables via the
/// vendored SQL catalog (exercising the catalog port end to end against the hermetic Postgres +
/// a `file://` warehouse), then writes real Parquet through the slice-2 writer chain
/// (`iceberg_writer::append_batches`). Each append's `update_table` projects the canonical
/// metadata into `iceberg_mirror.*`, so the read adapter serves exactly what was committed.
///
/// The catalog contracts assert file counts/paths and schema/type round-trips, all satisfied by
/// the real write→project→read path. `long`/`string` columns cover every type the contracts seed.
pub struct IcebergWriter {
    /// Shared with the read adapter — mirror rows land in the control plane's database.
    pool: PgPool,
    /// libpq DSN for the vendored `SqlCatalog` (it opens its own sqlx pool).
    pg_dsn: String,
    /// `file://` warehouse root; removed on drop.
    warehouse: TempDir,
}

/// Explicit column values for [`IcebergWriter::seed_arrays`], on plain Rust data (not
/// Arrow arrays) so callers in other crates do not cross the arrow-array version boundary.
/// One variant per loom logical type the graph fixtures need; extend as needed.
pub enum SeedCol<'a> {
    /// A non-null `long` column.
    Long(Vec<i64>),
    /// A nullable `long` column (`None` => SQL NULL — e.g. a dangling FK).
    NullableLong(Vec<Option<i64>>),
    /// A non-null `string` column.
    Str(Vec<&'a str>),
    /// A non-null `boolean` column.
    Bool(Vec<bool>),
    /// A nullable `double` column (`None` => SQL NULL).
    NullableDouble(Vec<Option<f64>>),
    /// A nullable `boolean` column (`None` => SQL NULL).
    NullableBool(Vec<Option<bool>>),
}

impl SeedCol<'_> {
    /// Build the arrow-array column for this data (kept inside `control-plane-postgres`
    /// so the arrow-array version never leaks across a crate boundary).
    fn to_array(&self) -> ArrayRef {
        use arrow_array::Float64Array;
        match self {
            SeedCol::Long(v) => Arc::new(Int64Array::from(v.clone())),
            SeedCol::NullableLong(v) => Arc::new(Int64Array::from(v.clone())),
            SeedCol::Str(v) => Arc::new(StringArray::from(v.clone())),
            SeedCol::Bool(v) => Arc::new(BooleanArray::from(v.clone())),
            SeedCol::NullableDouble(v) => Arc::new(Float64Array::from(v.clone())),
            SeedCol::NullableBool(v) => Arc::new(BooleanArray::from(v.clone())),
        }
    }
}

impl IcebergWriter {
    pub fn new(pool: PgPool, pg_dsn: String) -> Self {
        Self {
            pool,
            pg_dsn,
            warehouse: tempfile::tempdir().expect("warehouse temp dir"),
        }
    }

    fn iceberg_type(logical: &str) -> Type {
        match logical {
            "long" => Type::Primitive(PrimitiveType::Long),
            "integer" => Type::Primitive(PrimitiveType::Int),
            "double" => Type::Primitive(PrimitiveType::Double),
            "boolean" => Type::Primitive(PrimitiveType::Boolean),
            "string" => Type::Primitive(PrimitiveType::String),
            "date" => Type::Primitive(PrimitiveType::Date),
            "timestamp" => Type::Primitive(PrimitiveType::Timestamp),
            other => panic!("seed: unmapped logical type {other:?}"),
        }
    }

    async fn catalog(&self) -> SqlCatalog {
        let mut props = HashMap::new();
        props.insert(SQL_CATALOG_PROP_URI.to_string(), self.pg_dsn.clone());
        props.insert(
            SQL_CATALOG_PROP_WAREHOUSE.to_string(),
            format!("file://{}", self.warehouse.path().display()),
        );
        SqlCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load("loom", props)
            .await
            .expect("build vendored SqlCatalog")
    }

    /// Build the iceberg `SqlCatalog` for this writer's warehouse. Needed by
    /// e2e harnesses that wire the in-process serving engine for vector search.
    pub async fn sql_catalog(&self) -> SqlCatalog {
        self.catalog().await
    }

    /// Create `(ns, name)` in the vendored catalog from `columns` if it does not yet
    /// exist. `columns`: `(name, loom-logical-type, nullable)`. Shared by
    /// `seed` / `seed_arrays`.
    async fn ensure_table(
        &self,
        catalog: &SqlCatalog,
        ns: &str,
        name: &str,
        columns: &[(String, String, bool)],
    ) {
        let namespace = NamespaceIdent::new(ns.to_string());
        let _ = catalog.create_namespace(&namespace, HashMap::new()).await;
        let table_ident = TableIdent::new(namespace.clone(), name.to_string());
        if !catalog.table_exists(&table_ident).await.unwrap_or(false) {
            let fields: Vec<_> = columns
                .iter()
                .enumerate()
                .map(|(i, (cname, cty, nullable))| {
                    let id = (i + 1) as i32;
                    let f = if *nullable {
                        NestedField::optional(id, cname, Self::iceberg_type(cty))
                    } else {
                        NestedField::required(id, cname, Self::iceberg_type(cty))
                    };
                    Arc::new(f)
                })
                .collect();
            let schema = Schema::builder()
                .with_fields(fields)
                .build()
                .expect("build iceberg schema");
            let creation = TableCreation::builder()
                .name(name.to_string())
                .location(format!(
                    "file://{}/{}/{}",
                    self.warehouse.path().display(),
                    ns,
                    name
                ))
                .schema(schema)
                .build();
            catalog
                .create_table(&namespace, creation)
                .await
                .expect("create_table");
        }
    }

    /// Create the table (real Iceberg, via the catalog) if absent, then append one real Parquet
    /// file of that many rows per batch via the writer chain (each append projects the mirror).
    /// `columns`: `(name, loom-logical-type, nullable)`. Returns the per-batch loom snapshot ids.
    pub async fn seed(
        &self,
        ns: &str,
        name: &str,
        columns: &[(String, String, bool)],
        batches: &[usize],
    ) -> Vec<i64> {
        let catalog = self.catalog().await;
        self.ensure_table(&catalog, ns, name, columns).await;
        let table_ident = TableIdent::new(NamespaceIdent::new(ns.to_string()), name.to_string());

        // The mirror is projected inside the catalog's update_table during each append
        // (real Parquet via the writer chain), so the seeder no longer writes mirror rows
        // directly — it builds a real Arrow batch per requested row count and appends it.
        let table = catalog.load_table(&table_ident).await.expect("load_table");
        let current_schema = table.metadata().current_schema().clone();
        let arrow_schema = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(&current_schema).expect("arrow schema"),
        );

        let mut snapshots = Vec::new();
        for &rows in batches {
            let arrays: Vec<ArrayRef> = current_schema
                .as_struct()
                .fields()
                .iter()
                .map(|f| Self::column_array(f, rows))
                .collect();
            let batch = RecordBatch::try_new(arrow_schema.clone(), arrays).expect("record batch");
            // Reload so each append commits against the latest pointer.
            let table = catalog.load_table(&table_ident).await.expect("reload");
            crate::iceberg_writer::append_batches(&catalog, &table, vec![batch])
                .await
                .expect("append_batches");
            snapshots.push(self.latest_snapshot_id().await);
        }
        snapshots
    }

    /// Like `seed`, but appends ONE batch of *explicit* column values (real Parquet ->
    /// mirror projection), so tests can land arbitrary graph topologies (FK or join-table
    /// edges with specific values). Creates `(ns, name)` from `columns` if absent. `data`
    /// carries the column values in `columns` order as plain Rust (`SeedCol`) — NOT Arrow
    /// arrays, so callers in other crates never cross the arrow-array version boundary; the
    /// fixture builds the arrays here (arrow-array 57). The batch is built against the table's
    /// own Arrow schema so nullability/types match exactly. Returns the loom snapshot id.
    pub async fn seed_arrays(
        &self,
        ns: &str,
        name: &str,
        columns: &[(String, String, bool)],
        data: &[SeedCol<'_>],
    ) -> i64 {
        let catalog = self.catalog().await;
        self.ensure_table(&catalog, ns, name, columns).await;
        let table_ident = TableIdent::new(NamespaceIdent::new(ns.to_string()), name.to_string());
        let table = catalog.load_table(&table_ident).await.expect("load_table");
        let current_schema = table.metadata().current_schema().clone();
        let arrow_schema = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(&current_schema).expect("arrow schema"),
        );
        let arrays: Vec<ArrayRef> = data.iter().map(SeedCol::to_array).collect();
        let batch = RecordBatch::try_new(arrow_schema, arrays).expect("record batch");
        crate::iceberg_writer::append_batches(&catalog, &table, vec![batch])
            .await
            .expect("append_batches");
        self.latest_snapshot_id().await
    }

    /// Inline-append `rows` of `(id long, name string)` to `(ns, name)` via
    /// `inline_append` (mirror-only, no Parquet). `columns` is the table's logical
    /// schema. Returns the new loom snapshot id. Test-only.
    pub async fn inline(
        &self,
        ns: &str,
        name: &str,
        columns: &[(String, String, bool)],
        rows: &[(i64, &str)],
        run: uuid::Uuid,
    ) -> i64 {
        let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
        ]));
        let ids: Vec<i64> = rows.iter().map(|(i, _)| *i).collect();
        let names: Vec<&str> = rows.iter().map(|(_, n)| *n).collect();
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                std::sync::Arc::new(arrow_array::Int64Array::from(ids)),
                std::sync::Arc::new(arrow_array::StringArray::from(names)),
            ],
        )
        .expect("inline batch");
        let specs: Vec<control_plane_core::ColumnSpec> = columns
            .iter()
            .map(|(n, t, nullable)| control_plane_core::ColumnSpec {
                name: n.clone(),
                ty: t.clone(),
                nullable: *nullable,
            })
            .collect();
        let lineage = control_plane_core::LineageEvent {
            run_id: control_plane_core::RunId(run),
            event_type: control_plane_core::EventType::Complete,
            event_time: time::OffsetDateTime::now_utc(),
            inputs: vec![],
            outputs: vec![],
            payload: serde_json::json!({ "source": "inline-test" }),
        };
        let table = control_plane_core::TableRef {
            schema: ns.into(),
            name: name.into(),
        };
        crate::iceberg_inline::inline_append(
            &self.pool, &table, &specs, &batch, lineage, None, None,
        )
        .await
        .expect("inline_append")
        .0
    }

    /// Build a synthetic Arrow array of `rows` values for one column, typed to match its
    /// Iceberg primitive type. Only the types the catalog contracts seed (`long`, `string`)
    /// are supported, mirroring `iceberg_type`.
    fn column_array(field: &iceberg::spec::NestedField, rows: usize) -> ArrayRef {
        match field.field_type.as_ref() {
            Type::Primitive(PrimitiveType::Long) => {
                Arc::new(Int64Array::from((0..rows as i64).collect::<Vec<_>>()))
            }
            Type::Primitive(PrimitiveType::String) => Arc::new(StringArray::from(
                (0..rows).map(|i| format!("row{i}")).collect::<Vec<_>>(),
            )),
            other => panic!("seed: unsupported column type for real batch: {other:?}"),
        }
    }

    /// The most-recently allocated loom snapshot id. The seeder is single-writer, so right
    /// after an append (or a drop) this is the id that commit projected.
    async fn latest_snapshot_id(&self) -> i64 {
        let m: Option<i64> =
            sqlx::query_scalar("select max(snapshot_id) from iceberg_mirror.snapshot")
                .fetch_one(&self.pool)
                .await
                .expect("max snapshot");
        m.expect("at least one snapshot")
    }

    /// Attempt an inline append whose declared `columns` diverge from the live mirror
    /// schema, returning the error string. The batch itself stays `(id long, name string)`
    /// so only the declared schema diverges — exercising the detect+reject path. Test-only.
    pub async fn inline_expect_err(
        &self,
        ns: &str,
        name: &str,
        columns: &[(String, String, bool)],
    ) -> String {
        let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                std::sync::Arc::new(arrow_array::Int64Array::from(vec![9i64])),
                std::sync::Arc::new(arrow_array::StringArray::from(vec!["z"])),
            ],
        )
        .expect("inline batch");
        let specs: Vec<control_plane_core::ColumnSpec> = columns
            .iter()
            .map(|(n, t, nullable)| control_plane_core::ColumnSpec {
                name: n.clone(),
                ty: t.clone(),
                nullable: *nullable,
            })
            .collect();
        let lineage = control_plane_core::LineageEvent {
            run_id: control_plane_core::RunId(uuid::Uuid::from_u128(99)),
            event_type: control_plane_core::EventType::Complete,
            event_time: time::OffsetDateTime::now_utc(),
            inputs: vec![],
            outputs: vec![],
            payload: serde_json::json!({ "source": "inline-evolution-test" }),
        };
        let table = control_plane_core::TableRef {
            schema: ns.into(),
            name: name.into(),
        };
        crate::iceberg_inline::inline_append(
            &self.pool, &table, &specs, &batch, lineage, None, None,
        )
        .await
        .expect_err("expected schema-evolution rejection")
        .to_string()
    }

    /// Drop the table via the vendored catalog; the mirror is marked dropped in the same
    /// transaction (see `SqlCatalog::drop_table`). Returns the loom snapshot id at which it
    /// was dropped. The delete contract exercises the mirror's MVCC `end`-bound.
    pub async fn drop_table(&self, ns: &str, name: &str) -> i64 {
        let catalog = self.catalog().await;
        let ident = TableIdent::new(NamespaceIdent::new(ns.to_string()), name.to_string());
        catalog.drop_table(&ident).await.expect("drop_table");
        self.latest_snapshot_id().await
    }
}

/// A running ephemeral MinIO server. Killed and cleaned up on drop. Booted from the
/// vendored `minio` binary (path via `MINIO_BIN`); like `initdb` it won't run as root
/// on RE, so consumers must be `loom_fixture_test` targets.
pub struct MinioFixture {
    _data_dir: TempDir,
    server: std::process::Child,
    endpoint: String,
}

impl MinioFixture {
    /// Boot an ephemeral MinIO server. Requires `MINIO_BIN` to point at the minio
    /// binary. Panics on failure — test-only.
    pub fn start() -> Self {
        let bin = std::env::var("MINIO_BIN").expect("MINIO_BIN must point at the minio binary");
        let data_dir = tempfile::tempdir().expect("minio data tempdir");
        // Reserve a free port, then release it for minio to claim.
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve port");
            l.local_addr().unwrap().port()
        };
        let addr = format!("127.0.0.1:{port}");
        let server = std::process::Command::new(&bin)
            .arg("server")
            .arg(data_dir.path())
            .args(["--address", &addr])
            .env("MINIO_ROOT_USER", "minioadmin")
            .env("MINIO_ROOT_PASSWORD", "minioadmin")
            // Quiet, no update checks, no console.
            .env("MINIO_UPDATE", "off")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn minio");
        let endpoint = format!("http://{addr}");
        let fixture = Self {
            _data_dir: data_dir,
            server,
            endpoint,
        };
        fixture.wait_ready(port);
        fixture
    }

    pub fn endpoint(&self) -> String {
        self.endpoint.clone()
    }

    pub fn access_key(&self) -> &str {
        "minioadmin"
    }

    pub fn secret_key(&self) -> &str {
        "minioadmin"
    }

    /// Poll readiness via a raw TCP connect to the port (avoids reqwest::blocking).
    /// Polls up to ~15s in 50ms steps.
    fn wait_ready(&self, port: u16) {
        let addr = format!("127.0.0.1:{port}");
        for _ in 0..300 {
            if std::net::TcpStream::connect(&addr).is_ok() {
                // Give MinIO a moment to finish binding after accepting TCP.
                std::thread::sleep(Duration::from_millis(200));
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("minio did not become ready within ~15s");
    }

    /// Create `bucket` via a SigV4-signed `PUT /{bucket}` (no `mc` binary).
    pub async fn create_bucket(&self, bucket: &str) {
        use hmac::{Hmac, Mac};
        use sha2::{Digest, Sha256};
        type HmacSha256 = Hmac<Sha256>;

        let region = "us-east-1";
        let service = "s3";
        let host = self.endpoint.strip_prefix("http://").unwrap().to_string();
        // Timestamps: YYYYMMDDtHHMMSSZ and YYYYMMDD (UTC). `time` is already a dep.
        let now = time::OffsetDateTime::now_utc();
        let amz_date = now
            .format(
                &time::format_description::parse("[year][month][day]T[hour][minute][second]Z")
                    .unwrap(),
            )
            .unwrap();
        let date = now
            .format(&time::format_description::parse("[year][month][day]").unwrap())
            .unwrap();

        let payload_hash = hex::encode(Sha256::digest(b""));
        let canonical_uri = format!("/{bucket}");
        let canonical_headers =
            format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";
        let canonical_request = format!(
            "PUT\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );
        let scope = format!("{date}/{region}/{service}/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );

        let mac = |key: &[u8], msg: &str| {
            let mut m = HmacSha256::new_from_slice(key).unwrap();
            m.update(msg.as_bytes());
            m.finalize().into_bytes()
        };
        let k_date = mac(format!("AWS4{}", self.secret_key()).as_bytes(), &date);
        let k_region = mac(&k_date, region);
        let k_service = mac(&k_region, service);
        let k_signing = mac(&k_service, "aws4_request");
        let mut sig = HmacSha256::new_from_slice(&k_signing).unwrap();
        sig.update(string_to_sign.as_bytes());
        let signature = hex::encode(sig.finalize().into_bytes());

        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key()
        );

        // MinIO opens its listening socket before its object-storage backend is
        // ready to serve, and answers requests during that window with 503 Service
        // Unavailable. Under CI load that window outlasts the fixture's coarse TCP
        // readiness gate (`wait_ready`), which is what made this the flaky path:
        // the first PUT raced the backend and 503'd. So poll the *real* operation —
        // retry the PUT through any 503/transient error until the backend is up
        // (~15s budget), failing only on a genuine error status. SigV4 is signed
        // once above; its 15-min validity window comfortably covers the retries.
        let client = reqwest::Client::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let resp = client
                .put(format!("{}/{bucket}", self.endpoint))
                .header("Host", &host)
                .header("x-amz-content-sha256", &payload_hash)
                .header("x-amz-date", &amz_date)
                .header("Authorization", &authorization)
                .send()
                .await;
            match resp {
                // 200 = created; MinIO returns 409 BucketAlreadyOwnedByYou on re-create.
                Ok(r) if r.status().is_success() || r.status().as_u16() == 409 => return,
                // Still initializing (5xx, typically 503) — retry until the deadline.
                Ok(r) if r.status().is_server_error() => {
                    assert!(
                        Instant::now() < deadline,
                        "create_bucket failed: {} (minio not ready after ~15s)",
                        r.status()
                    );
                }
                // A non-5xx, non-2xx/409 status is a genuine error — fail fast.
                Ok(r) => panic!("create_bucket failed: {}", r.status()),
                // Transient connection error during startup — retry until the deadline.
                Err(e) => assert!(
                    Instant::now() < deadline,
                    "create_bucket request error after ~15s: {e}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for MinioFixture {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
        // TempDir removes itself on drop.
    }
}
