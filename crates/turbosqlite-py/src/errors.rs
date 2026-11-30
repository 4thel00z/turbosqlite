//! Exception classes and the mapping from SQLite result codes to them.

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use turbosqlite_core::{ffi as sql, Error};

create_exception!(
    turbosqlite,
    SqliteError,
    PyException,
    "An error reported by SQLite."
);
create_exception!(
    turbosqlite,
    IntegrityError,
    SqliteError,
    "A constraint was violated."
);
create_exception!(
    turbosqlite,
    BusyError,
    SqliteError,
    "The database is locked by another connection."
);
create_exception!(
    turbosqlite,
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
