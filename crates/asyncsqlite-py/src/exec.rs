//! Statement execution that builds Python results directly, with the
//! interpreter attached.

use asyncsqlite_core::{ffi as sql, Database};
use pyo3::ffi;
use pyo3::prelude::*;

use crate::convert;
use crate::errors::sqlite_error;

/// What a call returns: the first row, the first column of it, every row, or
/// the changed-row count.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    One,
    Value,
    All,
    Run,
}

/// Steps once: true on a row, false when done. Resets the statement on error.
///
/// # Safety
/// The caller holds the connection lock and `stmt` belongs to `db`.
#[inline(always)]
pub unsafe fn step(py: Python<'_>, db: &Database, stmt: *mut sql::sqlite3_stmt) -> PyResult<bool> {
    match sql::sqlite3_step(stmt) {
        sql::SQLITE_ROW => Ok(true),
        sql::SQLITE_DONE => Ok(false),
        rc => {
            let error = db.error(rc);
            sql::sqlite3_reset(stmt);
            Err(sqlite_error(py, error))
        }
    }
}

unsafe fn owned(py: Python<'_>, object: *mut ffi::PyObject) -> PyResult<Py<PyAny>> {
    Bound::from_owned_ptr_or_err(py, object).map(Bound::unbind)
}

unsafe fn first(
    py: Python<'_>,
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    kind: Kind,
) -> PyResult<Py<PyAny>> {
    let result = match step(py, db, stmt)? {
        false => Ok(py.None()),
        true if kind == Kind::One => owned(py, convert::row(stmt, sql::sqlite3_column_count(stmt))),
        true if sql::sqlite3_column_count(stmt) > 0 => owned(py, convert::column(stmt, 0)),
        true => Ok(py.None()),
    };
    sql::sqlite3_reset(stmt);
    result
}

unsafe fn every(
    py: Python<'_>,
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
) -> PyResult<Py<PyAny>> {
    let columns = sql::sqlite3_column_count(stmt);
    let mut rows: Vec<*mut ffi::PyObject> = Vec::new();
    let failure = loop {
        match step(py, db, stmt) {
            Ok(true) => {
                let row = convert::row(stmt, columns);
                if row.is_null() {
                    break Some(PyErr::fetch(py));
                }
                rows.push(row);
            }
            Ok(false) => break None,
            Err(err) => break Some(err),
        }
    };
    sql::sqlite3_reset(stmt);
    if let Some(err) = failure {
        rows.iter().for_each(|row| ffi::Py_DECREF(*row));
        return Err(err);
    }
    let list = ffi::PyList_New(rows.len() as ffi::Py_ssize_t);
    if list.is_null() {
        rows.iter().for_each(|row| ffi::Py_DECREF(*row));
        return Err(PyErr::fetch(py));
    }
    for (index, row) in rows.into_iter().enumerate() {
        ffi::PyList_SET_ITEM(list, index as ffi::Py_ssize_t, row);
    }
    owned(py, list)
}

unsafe fn changes(py: Python<'_>, db: &Database, stmt: *mut sql::sqlite3_stmt) -> PyResult<i64> {
    while step(py, db, stmt)? {}
    sql::sqlite3_reset(stmt);
    Ok(db.changes())
}

/// Binds `params`, runs the statement for `kind` and resets it.
///
/// # Safety
/// The caller holds the connection lock and `stmt` belongs to `db`.
pub unsafe fn run(
    py: Python<'_>,
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    params: Option<&Bound<'_, PyAny>>,
    kind: Kind,
) -> PyResult<Py<PyAny>> {
    convert::bind_params(py, db, stmt, params)?;
    match kind {
        Kind::One | Kind::Value => first(py, db, stmt, kind),
        Kind::All => every(py, db, stmt),
        Kind::Run => {
            let count = changes(py, db, stmt)?;
            Ok(count.into_pyobject(py)?.into_any().unbind())
        }
    }
}

/// Runs the statement once per parameter set; the total changed rows.
///
/// # Safety
/// As for [`run`].
pub unsafe fn run_many(
    py: Python<'_>,
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    rows: &Bound<'_, PyAny>,
) -> PyResult<i64> {
    let mut total = 0;
    for params in rows.try_iter()? {
        convert::bind_params(py, db, stmt, Some(&params?))?;
        total += changes(py, db, stmt)?;
    }
    Ok(total)
}
