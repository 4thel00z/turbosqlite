//! Exception classes and the mapping from SQLite result codes to them.

use asyncsqlite_core::{ffi as sql, Error};
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

create_exception!(
    asyncsqlite,
    SqliteError,
    PyException,
    "An error reported by SQLite."
);
create_exception!(
    asyncsqlite,
    IntegrityError,
    SqliteError,
    "A constraint was violated."
);
create_exception!(
    asyncsqlite,
    BusyError,
    SqliteError,
    "The database is locked by another connection."
);
create_exception!(
    asyncsqlite,
    InterruptedError,
    SqliteError,
    "The statement was interrupted."
);

/// The Python exception for `error`, with its extended result code as `code`.
pub fn sqlite_error(py: Python<'_>, error: Error) -> PyErr {
    let err = match error.primary_code() {
        sql::SQLITE_CONSTRAINT => IntegrityError::new_err(error.message),
        sql::SQLITE_BUSY | sql::SQLITE_LOCKED => BusyError::new_err(error.message),
        sql::SQLITE_INTERRUPT => InterruptedError::new_err(error.message),
        _ => SqliteError::new_err(error.message),
    };
    let _ = err.value(py).setattr("code", error.code);
    err
}

pub fn closed() -> PyErr {
    SqliteError::new_err("the connection is closed")
}
