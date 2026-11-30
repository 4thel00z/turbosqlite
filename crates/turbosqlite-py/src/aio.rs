//! The asyncio `AsyncConnection`: cheap statements run inline on the loop
//! thread under a time budget, the rest on one worker thread per connection.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use pyo3::intern;
use pyo3::prelude::*;
use turbosqlite_core::ram::Waiter;
use turbosqlite_core::{ffi as sql, Database, Error};

use crate::bridge::{self, Bridge, Completion};
use crate::connection::{self, Guard, Options, Shared};
use crate::errors::closed;
use crate::exec::{self, Kind};
use crate::values::{self, Output, Params};

const INLINE_BUDGET: Duration = Duration::from_micros(50);

enum Work {
    Call {
        sql: Arc<str>,
        params: Params,
        kind: Kind,
    },
    Many {
        sql: Arc<str>,
        rows: Vec<Params>,
    },
    Script(String),
    Durable,
    /// `raised`: an `async with` block left by an exception, which rolls an
    /// open transaction back whatever `commit_on_close` says.
    Close {
        raised: bool,
    },
}

struct Job {
    work: Work,
    future: Py<PyAny>,
    cancel: Arc<AtomicBool>,
    bridge: Arc<Bridge>,
}

fn cancelled() -> Error {
    Error::new(sql::SQLITE_INTERRUPT, "cancelled")
}

fn perform(state: &mut Guard<'_>, work: &Work) -> Result<Output, Error> {
    match work {
        Work::Call { sql, params, kind } => {
            let (db, stmt) = state.cached_detached(sql)?;
            // SAFETY: the connection is locked and the statement belongs to it.
            unsafe { values::run(db, stmt, params, *kind) }
        }
        Work::Many { sql, rows } => {
            let (db, stmt) = state.cached_detached(sql)?;
            // SAFETY: as above.
            unsafe { values::run_many(db, stmt, rows) }
        }
        Work::Script(script) => {
            let db = state
                .database()
                .map_err(|_| Error::new(sql::SQLITE_MISUSE, "the connection is closed"))?;
            db.exec(script).map(|()| Output::Nothing)
        }
        Work::Durable => {
            let db = state
                .database()
                .map_err(|_| Error::new(sql::SQLITE_MISUSE, "the connection is closed"))?;
            db.exec(connection::CHECKPOINT).map(|()| Output::Nothing)
        }
        Work::Close { raised } => {
            let commit = state.commit_on_close() && !raised;
            state.close(commit).map(|()| Output::Nothing)
        }
    }
}

/// Settles `future` once the page log is on disk.
fn durable_waiter(bridge: Arc<Bridge>, future: Py<PyAny>) -> Waiter {
    Box::new(move |outcome| {
        bridge.complete(Completion {
            future,
            outcome: outcome.map(|()| Output::Nothing),
        });
    })
}

fn serve(shared: Arc<Shared>, jobs: mpsc::Receiver<Job>, pending: Arc<AtomicUsize>) {
    for job in jobs {
        let closing = matches!(job.work, Work::Close { .. });
        let outcome = if job.cancel.load(Ordering::Relaxed) {
            Err(cancelled())
        } else {
            let mut state = shared.lock_detached();
            if let (Work::Durable, Some(store)) = (&job.work, state.store()) {
                drop(state);
                pending.fetch_sub(1, Ordering::AcqRel);
                store.when_durable(store.sealed(), durable_waiter(job.bridge, job.future));
                continue;
            }
            state.control.arm_cancel(Arc::clone(&job.cancel));
            let outcome = perform(&mut state, &job.work);
            state.control.disarm_cancel();
            outcome
        };
        pending.fetch_sub(1, Ordering::AcqRel);
        job.bridge.complete(Completion {
            future: job.future,
            outcome,
        });
        if closing {
            return;
        }
    }
}

/// Sets the job's cancel flag when its future is cancelled; the progress
/// handler then stops the statement within a thousand VM instructions.
#[pyclass]
struct CancelHook {
    flag: Arc<AtomicBool>,
}

#[pymethods]
impl CancelHook {
    fn __call__(&self, py: Python<'_>, future: &Bound<'_, PyAny>) -> PyResult<()> {
        if future.call_method0(intern!(py, "cancelled"))?.is_truthy()? {
            self.flag.store(true, Ordering::Relaxed);
        }
        Ok(())
    }
}

enum Inline {
    Done(PyResult<Py<PyAny>>),
    Declined,
}

/// An asyncio connection. Every method returns an awaitable future.
#[pyclass(frozen, module = "turbosqlite")]
pub struct AsyncConnection {
    shared: Arc<Shared>,
    jobs: mpsc::Sender<Job>,
    pending: Arc<AtomicUsize>,
    bridge: OnceLock<Arc<Bridge>>,
    inline: bool,
    inline_writes: bool,
}

impl AsyncConnection {
    fn bridge(&self, py: Python<'_>) -> PyResult<Arc<Bridge>> {
        if let Some(bridge) = self.bridge.get() {
            return Ok(Arc::clone(bridge));
        }
        let bridge = Bridge::attach(py)?;
        if self.bridge.set(Arc::clone(&bridge)).is_err() {
            bridge.detach_reader(py);
        }
        self.bridge.get().cloned().ok_or_else(closed)
    }

    fn try_inline(
        &self,
        py: Python<'_>,
        state: &mut Guard<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        kind: Kind,
    ) -> Inline {
        if !state.is_open() || state.worker_only(sql) {
            return Inline::Declined;
        }
        let in_transaction = state.database().is_ok_and(|db| db.in_transaction());
        let (db, stmt) = match state.cached(py, sql) {
            Ok((db, stmt)) => (db as *const Database, stmt),
            Err(err) => return Inline::Done(Err(err)),
        };
        // SAFETY: the connection is locked and the statement belongs to it.
        let readonly = unsafe { sql::sqlite3_stmt_readonly(stmt) != 0 };
        if !readonly && !(self.inline_writes && !in_transaction) {
            return Inline::Declined;
        }
        state.control.arm_deadline(INLINE_BUDGET);
        // SAFETY: as above; `db` points into the locked state, which outlives the call.
        let result = unsafe { exec::run(py, &*db, stmt, params, kind) };
        if state.control.disarm_deadline() {
            state.mark_worker_only(sql);
            return Inline::Declined;
        }
        Inline::Done(result)
    }

    fn enqueue(
        &self,
        py: Python<'_>,
        bridge: Arc<Bridge>,
        future: Bound<'_, PyAny>,
        work: Work,
    ) -> PyResult<Py<PyAny>> {
        let cancel = Arc::new(AtomicBool::new(false));
        let hook = CancelHook {
            flag: Arc::clone(&cancel),
        };
        future.call_method1(intern!(py, "add_done_callback"), (hook,))?;
        self.pending.fetch_add(1, Ordering::AcqRel);
        let job = Job {
            work,
            future: future.clone().unbind(),
            cancel,
            bridge,
        };
        if self.jobs.send(job).is_err() {
            self.pending.fetch_sub(1, Ordering::AcqRel);
            return Err(closed());
        }
        Ok(future.unbind())
    }

    fn submit(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        kind: Kind,
    ) -> PyResult<Py<PyAny>> {
        let bridge = self.bridge(py)?;
        let future = bridge.create_future(py)?;
        if self.inline && self.pending.load(Ordering::Acquire) == 0 {
            if let Some(mut state) = self.shared.try_lock() {
                if let Inline::Done(result) = self.try_inline(py, &mut state, sql, params, kind) {
                    drop(state);
                    bridge::settle(py, &future, result);
                    return Ok(future.unbind());
                }
            }
        }
        let work = Work::Call {
            sql: Arc::from(sql),
            params: values::extract(py, params)?,
            kind,
        };
        self.enqueue(py, bridge, future, work)
    }

    fn submit_work(&self, py: Python<'_>, work: Work) -> PyResult<Py<PyAny>> {
        let bridge = self.bridge(py)?;
        let future = bridge.create_future(py)?;
        self.enqueue(py, bridge, future, work)
    }
}

impl Drop for AsyncConnection {
    fn drop(&mut self) {
        let Some(bridge) = self.bridge.get() else {
            return;
        };
        Python::attach(|py| bridge.detach_reader(py));
    }
}

#[pymethods]
impl AsyncConnection {
    /// The first row as a tuple, or None.
    #[pyo3(signature = (sql, params = None))]
    fn one(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.submit(py, sql, params, Kind::One)
    }

    /// The first column of the first row, or None.
    #[pyo3(signature = (sql, params = None))]
    fn value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.submit(py, sql, params, Kind::Value)
    }

    /// Every row as a list of tuples.
    #[pyo3(signature = (sql, params = None))]
    fn all(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.submit(py, sql, params, Kind::All)
    }

    /// Runs the statement to completion; the number of changed rows.
    #[pyo3(signature = (sql, params = None))]
    fn run(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.submit(py, sql, params, Kind::Run)
    }

    /// Runs the statement once per parameter set on the worker; the total changed rows.
    fn many(&self, py: Python<'_>, sql: &str, rows: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let rows = rows
            .try_iter()?
            .map(|params| values::extract(py, Some(&params?)))
            .collect::<PyResult<Vec<_>>>()?;
        self.submit_work(
            py,
            Work::Many {
                sql: Arc::from(sql),
                rows,
            },
        )
    }

    /// Runs one or more statements without parameters on the worker.
    fn execute(&self, py: Python<'_>, script: &str) -> PyResult<Py<PyAny>> {
        self.submit_work(py, Work::Script(script.to_owned()))
    }

    /// A statement handle for `sql`; it shares the connection's statement cache.
    fn prepare(slf: &Bound<'_, Self>, sql: &str) -> AsyncStatement {
        AsyncStatement {
            connection: slf.clone().unbind(),
            sql: sql.to_owned(),
        }
    }

    /// Resolves once every commit made so far, including queued writes, is on
    /// disk: the page log for a RAM-first database, a WAL checkpoint otherwise.
    fn durable(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let bridge = self.bridge(py)?;
        let future = bridge.create_future(py)?;
        let idle = self.pending.load(Ordering::Acquire) == 0;
        let store = idle
            .then(|| self.shared.try_lock().and_then(|state| state.store()))
            .flatten();
        let Some(store) = store else {
            return self.enqueue(py, bridge, future, Work::Durable);
        };
        store.when_durable(
            store.sealed(),
            durable_waiter(bridge, future.clone().unbind()),
        );
        Ok(future.unbind())
    }

    /// Closes the connection once every queued job has run: commits an open
    /// transaction (rolls it back with `commit_on_close=False`) and resolves
    /// once every commit is on disk.
    fn close(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.submit_work(py, Work::Close { raised: false })
    }

    fn __aenter__(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        let future = slf.get().bridge(py)?.create_future(py)?;
        bridge::settle(py, &future, Ok(slf.clone().into_any().unbind()));
        Ok(future.unbind())
    }

    /// Closes the connection; an open transaction is rolled back when the
    /// block raised.
    fn __aexit__(
        &self,
        py: Python<'_>,
        kind: &Bound<'_, PyAny>,
        _value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let raised = !kind.is_none();
        self.submit_work(py, Work::Close { raised })
    }
}

/// A statement bound to an `AsyncConnection`.
#[pyclass(frozen, module = "turbosqlite")]
pub struct AsyncStatement {
    connection: Py<AsyncConnection>,
    sql: String,
}

#[pymethods]
impl AsyncStatement {
    #[pyo3(signature = (params = None))]
    fn one(&self, py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        self.connection
            .get()
            .submit(py, &self.sql, params, Kind::One)
    }

    #[pyo3(signature = (params = None))]
    fn value(&self, py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        self.connection
            .get()
            .submit(py, &self.sql, params, Kind::Value)
    }

    #[pyo3(signature = (params = None))]
    fn all(&self, py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        self.connection
            .get()
            .submit(py, &self.sql, params, Kind::All)
    }

    #[pyo3(signature = (params = None))]
    fn run(&self, py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        self.connection
            .get()
            .submit(py, &self.sql, params, Kind::Run)
    }

    fn many(&self, py: Python<'_>, rows: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.connection.get().many(py, &self.sql, rows)
    }

    #[getter]
    fn sql(&self) -> &str {
        &self.sql
    }
}

/// Opens a database for asyncio. Read-only statements run inline on the loop
/// thread when the connection is idle and they finish within 50 us; anything
/// slower, and every write, runs on the connection's worker thread.
///
/// With `ram=True` (see `connect`) autocommit writes run inline as well,
/// since a commit no longer touches the disk. `commit_on_close` works as in
/// `connect`.
#[pyfunction]
#[pyo3(signature = (
    path, *, exclusive = true, timeout = 5.0, inline = true, ram = false, commit_on_close = true
))]
pub fn connect_async(
    py: Python<'_>,
    path: &str,
    exclusive: bool,
    timeout: f64,
    inline: bool,
    ram: bool,
    commit_on_close: bool,
) -> PyResult<AsyncConnection> {
    let options = Options {
        exclusive,
        timeout: connection::duration(timeout)?,
        budget_checks: true,
        ram,
        commit_on_close,
    };
    let shared = connection::open(py, path, &options)?;
    let (jobs, receiver) = mpsc::channel();
    let pending = Arc::new(AtomicUsize::new(0));
    let worker_shared = Arc::clone(&shared);
    let worker_pending = Arc::clone(&pending);
    std::thread::Builder::new()
        .name("turbosqlite-worker".into())
        .spawn(move || serve(worker_shared, receiver, worker_pending))?;
    Ok(AsyncConnection {
        shared,
        jobs,
        pending,
        bridge: OnceLock::new(),
        inline,
        inline_writes: ram,
    })
}
