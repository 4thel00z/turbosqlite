//! The synchronous `Connection` and `Statement` classes.

use std::ffi::CStr;
use std::sync::Arc;

use pyo3::prelude::*;
use turbosqlite_core::ffi as sql;

use crate::connection::{self, Guard, Options, Prepared, Shared};
use crate::errors::sqlite_error;
use crate::exec::{self, Kind};

/// A prepared statement bound to its connection.
#[pyclass(frozen, module = "turbosqlite")]
pub struct Statement {
    prepared: Prepared,
}

impl Statement {
    fn call(
        &self,
        py: Python<'_>,
        params: Option<&Bound<'_, PyAny>>,
        kind: Kind,
    ) -> PyResult<Py<PyAny>> {
        let state = self.prepared.shared.lock(py);
        let db = state.database()?;
        let statement = self.prepared.statement(&state)?;
        // SAFETY: the connection is locked and the statement belongs to it.
        unsafe { exec::run(py, db, statement.raw(), params, kind) }
    }
}

pub fn column_names(raw: *mut sql::sqlite3_stmt) -> Vec<String> {
    // SAFETY: callers hold the connection lock; names are owned by the statement.
    unsafe {
        (0..sql::sqlite3_column_count(raw))
            .map(|index| {
                let name = sql::sqlite3_column_name(raw, index);
                if name.is_null() {
                    return String::new();
                }
                CStr::from_ptr(name).to_string_lossy().into_owned()
            })
            .collect()
    }
}

#[pymethods]
impl Statement {
    /// The first row as a tuple, or None.
    #[pyo3(signature = (params = None))]
    fn one(&self, py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        self.call(py, params, Kind::One)
    }

    /// The first column of the first row, or None.
    #[pyo3(signature = (params = None))]
    fn value(&self, py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        self.call(py, params, Kind::Value)
    }

    /// Every row as a list of tuples.
    #[pyo3(signature = (params = None))]
    fn all(&self, py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        self.call(py, params, Kind::All)
    }

    /// Runs the statement to completion and returns the number of changed rows.
    #[pyo3(signature = (params = None))]
    fn run(&self, py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        self.call(py, params, Kind::Run)
    }

    /// Runs the statement once per parameter set and returns the total changed rows.
    fn many(&self, py: Python<'_>, rows: &Bound<'_, PyAny>) -> PyResult<i64> {
        let state = self.prepared.shared.lock(py);
        let db = state.database()?;
        let statement = self.prepared.statement(&state)?;
        // SAFETY: as in `call`.
        unsafe { exec::run_many(py, db, statement.raw(), rows) }
    }

    #[getter]
    fn columns(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let state = self.prepared.shared.lock(py);
        Ok(column_names(self.prepared.statement(&state)?.raw()))
    }

    #[getter]
    fn readonly(&self, py: Python<'_>) -> PyResult<bool> {
        let state = self.prepared.shared.lock(py);
        let statement = self.prepared.statement(&state)?;
        // SAFETY: the connection is locked.
        Ok(unsafe { statement.readonly() })
    }
}

/// A connection. Methods taking SQL text reuse a cached prepared statement.
#[pyclass(frozen, module = "turbosqlite")]
pub struct Connection {
    shared: Arc<Shared>,
}

impl Connection {
    fn call(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        kind: Kind,
    ) -> PyResult<Py<PyAny>> {
        let mut state = self.shared.lock(py);
        let (db, stmt) = state.cached(py, sql)?;
        // SAFETY: the connection is locked and the statement belongs to it.
        unsafe { exec::run(py, db, stmt, params, kind) }
    }
}

#[pymethods]
impl Connection {
    /// Runs one or more statements without parameters.
    fn execute(&self, py: Python<'_>, script: &str) -> PyResult<()> {
        let state = self.shared.lock(py);
        state
            .database()?
            .exec(script)
            .map_err(|error| sqlite_error(py, error))
    }

    fn prepare(&self, py: Python<'_>, sql: &str) -> PyResult<Statement> {
        Ok(Statement {
            prepared: Prepared::prepare(py, &self.shared, sql)?,
        })
    }

    #[pyo3(signature = (sql, params = None))]
    fn one(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.call(py, sql, params, Kind::One)
    }

    #[pyo3(signature = (sql, params = None))]
    fn value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.call(py, sql, params, Kind::Value)
    }

    #[pyo3(signature = (sql, params = None))]
    fn all(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.call(py, sql, params, Kind::All)
    }

    #[pyo3(signature = (sql, params = None))]
    fn run(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.call(py, sql, params, Kind::Run)
    }

    fn many(&self, py: Python<'_>, sql: &str, rows: &Bound<'_, PyAny>) -> PyResult<i64> {
        let mut state = self.shared.lock(py);
        let (db, stmt) = state.cached(py, sql)?;
        // SAFETY: as in `call`.
        unsafe { exec::run_many(py, db, stmt, rows) }
    }

    #[getter]
    fn last_rowid(&self, py: Python<'_>) -> PyResult<i64> {
        Ok(self.shared.lock(py).database()?.last_insert_rowid())
    }

    #[getter]
    fn total_changes(&self, py: Python<'_>) -> PyResult<i64> {
        Ok(self.shared.lock(py).database()?.total_changes())
    }

    #[getter]
    fn in_transaction(&self, py: Python<'_>) -> PyResult<bool> {
        Ok(self.shared.lock(py).database()?.in_transaction())
    }

    /// Blocks until every commit so far is on disk: the page log for a
    /// RAM-first database, a WAL checkpoint otherwise.
    fn durable(&self, py: Python<'_>) -> PyResult<()> {
        let state = self.shared.lock(py);
        let Some(store) = state.store() else {
            return state
                .database()?
                .exec(connection::CHECKPOINT)
                .map_err(|error| sqlite_error(py, error));
        };
        drop(state);
        let seq = store.sealed();
        py.detach(|| store.wait_durable(seq))
            .map_err(|error| sqlite_error(py, error))
    }

    /// Commits an open transaction (rolls it back with
    /// `commit_on_close=False`), waits until every commit is on disk and
    /// closes the connection.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let state = self.shared.lock(py);
        let commit = state.commit_on_close();
        self.end(py, state, commit)
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Closes the connection; an open transaction is rolled back when the
    /// block raised.
    fn __exit__(
        &self,
        py: Python<'_>,
        kind: &Bound<'_, PyAny>,
        _value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let state = self.shared.lock(py);
        let commit = state.commit_on_close() && kind.is_none();
        self.end(py, state, commit)
    }
}

impl Connection {
    fn end(&self, py: Python<'_>, mut state: Guard<'_>, commit: bool) -> PyResult<()> {
        py.detach(|| state.close(commit))
            .map_err(|error| sqlite_error(py, error))
    }
}

/// Opens a database. File databases default to WAL with exclusive locking,
/// `synchronous=NORMAL`, a large page cache and memory-mapped reads. A locked
/// database is retried for `timeout` seconds before BusyError.
///
/// With `ram=True` the database lives in memory: commits return once they
/// are in RAM, a background thread appends them to `<path>-ramlog`, and
/// `durable()` waits until they are on disk. One process owns the file.
///
/// `close()` commits a transaction left open unless `commit_on_close=False`,
/// which rolls it back; leaving a `with` block by an exception rolls it back
/// either way.
#[pyfunction]
#[pyo3(signature = (path, *, exclusive = true, timeout = 5.0, ram = false, commit_on_close = true))]
pub fn connect(
    py: Python<'_>,
    path: &str,
    exclusive: bool,
    timeout: f64,
    ram: bool,
    commit_on_close: bool,
) -> PyResult<Connection> {
    let options = Options {
        exclusive,
        timeout: connection::duration(timeout)?,
        budget_checks: false,
        ram,
        commit_on_close,
    };
    Ok(Connection {
        shared: connection::open(py, path, &options)?,
    })
}
