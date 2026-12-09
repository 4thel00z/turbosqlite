//! Connection state shared by the sync and async faces, and its locking rules.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::ffi::{c_int, c_void};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, MutexGuard};
use pyo3::ffi;
use pyo3::prelude::*;
use turbosqlite_core::ram::{self, Store};
use turbosqlite_core::{ffi as sql, Database, Statement as RawStatement};

use crate::errors::{closed, sqlite_error};

const CACHE_CAPACITY: usize = 256;
const MMAP_SIZE: i64 = 1 << 34;
const CACHE_KIB: i64 = 256 * 1024;
const RAM_CACHE_KIB: i64 = 16 * 1024;
/// What `durable()` runs on a database that is not RAM-first: a checkpoint
/// syncs the WAL and the database file, with `F_FULLFSYNC` on macOS like the
/// page log; automatic checkpoints keep plain fsync.
pub const CHECKPOINT: &str = "pragma checkpoint_fullfsync=1; pragma wal_checkpoint(passive); \
                              pragma checkpoint_fullfsync=0";
const PROGRESS_INSTRUCTIONS: c_int = 1000;

/// What the progress handler stops a statement for: a cancelled job, or an
/// inline run past its deadline. Only the lock holder touches it.
#[derive(Default)]
pub struct Control {
    deadline: Cell<Option<Instant>>,
    tripped: Cell<bool>,
    cancel: RefCell<Option<Arc<AtomicBool>>>,
}

impl Control {
    pub fn arm_deadline(&self, budget: Duration) {
        self.tripped.set(false);
        self.deadline.set(Some(Instant::now() + budget));
    }

    /// Clears the deadline and reports whether it stopped the statement.
    pub fn disarm_deadline(&self) -> bool {
        self.deadline.set(None);
        self.tripped.replace(false)
    }

    pub fn arm_cancel(&self, flag: Arc<AtomicBool>) {
        self.cancel.replace(Some(flag));
    }

    pub fn disarm_cancel(&self) {
        self.cancel.replace(None);
    }

    fn should_stop(&self) -> bool {
        let cancelled = self
            .cancel
            .borrow()
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed));
        if cancelled {
            return true;
        }
        let Some(deadline) = self.deadline.get() else {
            return false;
        };
        if Instant::now() < deadline {
            return false;
        }
        self.tripped.set(true);
        true
    }
}

unsafe extern "C" fn check_control(control: *mut c_void) -> c_int {
    let control = &*(control as *const Control);
    c_int::from(control.should_stop())
}

/// Busy handler: sleeps 1 ms per attempt, detached from the interpreter when
/// attached, until the attempts reach the timeout in milliseconds carried in
/// the argument pointer.
unsafe extern "C" fn wait_when_busy(timeout_ms: *mut c_void, attempt: c_int) -> c_int {
    if attempt as usize >= timeout_ms as usize {
        return 0;
    }
    let pause = Duration::from_millis(1);
    if ffi::PyGILState_Check() == 0 {
        std::thread::sleep(pause);
        return 1;
    }
    let thread = ffi::PyEval_SaveThread();
    std::thread::sleep(pause);
    ffi::PyEval_RestoreThread(thread);
    1
}

struct Cached {
    statement: RawStatement,
    worker_only: bool,
}

/// sqlite-vector names whose work runs as a C loop inside a virtual table or function,
/// where the progress handler behind the inline budget and cancellation never fires.
const VECTOR_SCANS: [&str; 3] = ["vector_full_scan", "vector_quantize", "vector_preload"];

impl Cached {
    fn new(statement: RawStatement, sql: &str) -> Self {
        let lower = sql.to_ascii_lowercase();
        let worker_only = VECTOR_SCANS.iter().any(|name| lower.contains(name));
        Self {
            statement,
            worker_only,
        }
    }
}

pub struct State {
    db: Option<Database>,
    cache: HashMap<String, Cached>,
    prepared: Vec<Option<RawStatement>>,
    free: Vec<usize>,
    pub control: Box<Control>,
    store: Option<Arc<Store>>,
    commit_on_close: bool,
}

impl State {
    pub fn database(&self) -> PyResult<&Database> {
        self.db.as_ref().ok_or_else(closed)
    }

    fn finalize_cache(&mut self) {
        for (_, cached) in self.cache.drain() {
            // SAFETY: the state is locked and cached statements are never shared.
            unsafe { cached.statement.finalize() };
        }
    }

    fn finalize_prepared(&mut self) {
        self.free.clear();
        for statement in self.prepared.drain(..).flatten() {
            // SAFETY: the state is locked and a slot is the only way to reach its statement.
            unsafe { statement.finalize() };
        }
    }

    /// Takes ownership of a statement and returns the slot it is kept in.
    fn keep(&mut self, statement: RawStatement) -> usize {
        let Some(slot) = self.free.pop() else {
            self.prepared.push(Some(statement));
            return self.prepared.len() - 1;
        };
        self.prepared[slot] = Some(statement);
        slot
    }

    /// The statement in `slot`, or the closed error once the connection has closed.
    fn prepared(&self, slot: usize) -> PyResult<&RawStatement> {
        self.prepared
            .get(slot)
            .and_then(Option::as_ref)
            .ok_or_else(closed)
    }

    fn discard(&mut self, slot: usize) {
        let Some(statement) = self.prepared.get_mut(slot).and_then(Option::take) else {
            return;
        };
        // SAFETY: the state is locked and the slot's owner is gone.
        unsafe { statement.finalize() };
        self.free.push(slot);
    }

    /// The cached statement for `sql`, prepared on first use.
    pub fn cached(
        &mut self,
        py: Python<'_>,
        sql: &str,
    ) -> PyResult<(&Database, *mut sql::sqlite3_stmt)> {
        if !self.cache.contains_key(sql) {
            let statement = self
                .database()?
                .prepare(sql)
                .map_err(|error| sqlite_error(py, error))?;
            if self.cache.len() >= CACHE_CAPACITY {
                self.finalize_cache();
            }
            self.cache
                .insert(sql.to_owned(), Cached::new(statement, sql));
        }
        let raw = self
            .cache
            .get(sql)
            .map(|cached| cached.statement.raw())
            .ok_or_else(closed)?;
        Ok((self.database()?, raw))
    }

    /// Like [`State::cached`], without Python: for the worker thread.
    pub fn cached_detached(
        &mut self,
        sql: &str,
    ) -> turbosqlite_core::Result<(&Database, *mut sql::sqlite3_stmt)> {
        let gone = || turbosqlite_core::Error::new(sql::SQLITE_MISUSE, "the connection is closed");
        if !self.cache.contains_key(sql) {
            let statement = self.db.as_ref().ok_or_else(gone)?.prepare(sql)?;
            if self.cache.len() >= CACHE_CAPACITY {
                self.finalize_cache();
            }
            self.cache
                .insert(sql.to_owned(), Cached::new(statement, sql));
        }
        let raw = self
            .cache
            .get(sql)
            .map(|cached| cached.statement.raw())
            .ok_or_else(gone)?;
        Ok((self.db.as_ref().ok_or_else(gone)?, raw))
    }

    pub fn worker_only(&self, sql: &str) -> bool {
        self.cache.get(sql).is_some_and(|cached| cached.worker_only)
    }

    pub fn mark_worker_only(&mut self, sql: &str) {
        if let Some(cached) = self.cache.get_mut(sql) {
            cached.worker_only = true;
        }
    }

    /// The RAM store behind a RAM-first connection.
    pub fn store(&self) -> Option<Arc<Store>> {
        self.store.clone()
    }

    /// Ends a transaction left open, committing it when `commit` is set and
    /// rolling it back otherwise, then closes the handle once every commit
    /// is on disk, so it may wait for the disk. A RAM-first database flushes
    /// and checkpoints its page log; any other runs the WAL checkpoint
    /// `durable()` runs. Reports the first step that failed; the handle is
    /// closed either way, and a commit that fails is rolled back. Every
    /// prepared statement is finalized first, so the handle releases the
    /// file even while `Statement` objects are still referenced.
    pub fn close(&mut self, commit: bool) -> turbosqlite_core::Result<()> {
        self.finalize_cache();
        self.finalize_prepared();
        let Some(db) = self.db.take() else {
            return Ok(());
        };
        let ended = match (db.in_transaction(), commit) {
            (false, _) => Ok(()),
            (true, true) => db.exec("commit"),
            (true, false) => db.exec("rollback"),
        };
        let checkpointed = match self.store {
            Some(_) => Ok(()),
            None => db.exec(CHECKPOINT),
        };
        drop(db);
        let flushed = self.store.take().map_or(Ok(()), |store| store.close());
        ended.and(checkpointed).and(flushed)
    }

    /// Whether a plain close commits an open transaction.
    pub fn commit_on_close(&self) -> bool {
        self.commit_on_close
    }

    pub fn is_open(&self) -> bool {
        self.db.is_some()
    }
}

impl Drop for State {
    fn drop(&mut self) {
        let _ = self.close(self.commit_on_close);
    }
}

pub struct Shared {
    state: Mutex<State>,
    retired: Mutex<Vec<usize>>,
    has_retired: AtomicBool,
}

pub type Guard<'a> = MutexGuard<'a, State>;

impl Shared {
    fn new(db: Database, store: Option<Arc<Store>>, commit_on_close: bool) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                db: Some(db),
                cache: HashMap::new(),
                prepared: Vec::new(),
                free: Vec::new(),
                control: Box::default(),
                store,
                commit_on_close,
            }),
            retired: Mutex::new(Vec::new()),
            has_retired: AtomicBool::new(false),
        })
    }

    /// Locks the connection without ever waiting for it while attached to the
    /// interpreter: a holder may itself be waiting for the interpreter.
    pub fn lock(&self, py: Python<'_>) -> Guard<'_> {
        let guard = match self.state.try_lock() {
            Some(guard) => guard,
            None => py.detach(|| self.state.lock()),
        };
        self.reap(guard)
    }

    pub fn try_lock(&self) -> Option<Guard<'_>> {
        self.state.try_lock().map(|guard| self.reap(guard))
    }

    /// Locks from a thread that is not attached to the interpreter.
    pub fn lock_detached(&self) -> Guard<'_> {
        self.reap(self.state.lock())
    }

    fn reap<'a>(&self, mut guard: Guard<'a>) -> Guard<'a> {
        if !self.has_retired.load(Ordering::Acquire) {
            return guard;
        }
        let retired = std::mem::take(&mut *self.retired.lock());
        self.has_retired.store(false, Ordering::Release);
        for slot in retired {
            guard.discard(slot);
        }
        guard
    }

    fn retire(&self, slot: usize) {
        self.retired.lock().push(slot);
        self.has_retired.store(true, Ordering::Release);
    }
}

/// A slot in its connection's table of prepared statements. The connection
/// owns the statement and finalizes it on close; dropping this queues the
/// slot for the next lock holder to finalize and reuse.
pub struct Prepared {
    pub shared: Arc<Shared>,
    slot: usize,
}

impl Prepared {
    pub fn prepare(py: Python<'_>, shared: &Arc<Shared>, sql: &str) -> PyResult<Self> {
        let mut state = shared.lock(py);
        let statement = state
            .database()?
            .prepare(sql)
            .map_err(|error| sqlite_error(py, error))?;
        Ok(Self {
            shared: Arc::clone(shared),
            slot: state.keep(statement),
        })
    }

    /// The statement, for as long as the caller holds the connection lock.
    pub fn statement<'a>(&self, state: &'a State) -> PyResult<&'a RawStatement> {
        state.prepared(self.slot)
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        self.shared.retire(self.slot);
    }
}

fn file_backed(path: &str) -> bool {
    !(path.is_empty() || path == ":memory:" || path.contains("mode=memory"))
}

pub struct Options {
    pub exclusive: bool,
    pub timeout: Duration,
    pub budget_checks: bool,
    pub ram: bool,
    pub commit_on_close: bool,
}

fn configure(db: &Database, path: &str, options: &Options) -> turbosqlite_core::Result<()> {
    let timeout_ms = options.timeout.as_millis() as usize;
    // SAFETY: the handle is open; the argument is a number, never dereferenced.
    unsafe { sql::sqlite3_busy_handler(db.raw(), Some(wait_when_busy), timeout_ms as *mut c_void) };
    if !file_backed(path) {
        return Ok(());
    }
    if options.exclusive {
        db.exec("pragma locking_mode=exclusive")?;
    }
    db.exec(&format!(
        "pragma journal_mode=wal; pragma synchronous=normal; pragma temp_store=memory; \
         pragma mmap_size={MMAP_SIZE}; pragma cache_size=-{CACHE_KIB};"
    ))
}

/// RAM-first settings: the image is in memory, so the rollback journal is
/// too, and commits need no sync because the page log provides durability.
fn configure_ram(db: &Database) -> turbosqlite_core::Result<()> {
    db.exec(&format!(
        "pragma locking_mode=exclusive; pragma journal_mode=memory; pragma synchronous=off; \
         pragma temp_store=memory; pragma cache_size=-{RAM_CACHE_KIB};"
    ))
}

fn open_database(
    path: &str,
    options: &Options,
) -> turbosqlite_core::Result<(Database, Option<Arc<Store>>)> {
    if options.ram && file_backed(path) {
        let (db, store) = ram::open(path)?;
        configure_ram(&db)?;
        return Ok((db, Some(store)));
    }
    let db = Database::open(path)?;
    configure(&db, path, options)?;
    Ok((db, None))
}

pub fn open(py: Python<'_>, path: &str, options: &Options) -> PyResult<Arc<Shared>> {
    let (db, store) = py
        .detach(|| open_database(path, options))
        .map_err(|error| sqlite_error(py, error))?;
    let shared = Shared::new(db, store, options.commit_on_close);
    if options.budget_checks {
        let state = shared.lock(py);
        let control: *const Control = &*state.control;
        // SAFETY: the control box lives as long as the state, which outlives the handle.
        unsafe {
            sql::sqlite3_progress_handler(
                state.database()?.raw(),
                PROGRESS_INSTRUCTIONS,
                Some(check_control),
                control as *mut c_void,
            )
        };
    }
    Ok(shared)
}

pub fn duration(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds).map_err(|_| {
        pyo3::exceptions::PyValueError::new_err("timeout must be a non-negative number")
    })
}
