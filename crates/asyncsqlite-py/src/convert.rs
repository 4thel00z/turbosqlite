//! Python values to SQLite bindings and SQLite rows to Python objects.

use std::ffi::{c_int, CStr};
use std::ptr;

use asyncsqlite_core::ffi as sql;
use asyncsqlite_core::Database;
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString};

use crate::errors::sqlite_error;

/// Binds `params` to every parameter of `stmt`. Text and blob values are bound
/// without a copy: they point into the Python objects, which outlive the step
/// because the caller holds `params` for the whole execution, and every
/// execution rebinds all parameters before it steps.
///
/// # Safety
/// The caller holds the connection lock and `stmt` belongs to `db`.
pub unsafe fn bind_params(
    py: Python<'_>,
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    params: Option<&Bound<'_, PyAny>>,
) -> PyResult<()> {
    let expected = sql::sqlite3_bind_parameter_count(stmt);
    let Some(params) = params else {
        if expected == 0 {
            return Ok(());
        }
        return Err(PyValueError::new_err(format!(
            "statement takes {expected} parameters, none given"
        )));
    };
    let result = bind_all(py, db, stmt, params, expected);
    if result.is_err() {
        sql::sqlite3_clear_bindings(stmt);
    }
    result
}

unsafe fn bind_all(
    py: Python<'_>,
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    params: &Bound<'_, PyAny>,
    expected: c_int,
) -> PyResult<()> {
    let raw = params.as_ptr();
    if ffi::PyTuple_CheckExact(raw) != 0 {
        let given = ffi::PyTuple_GET_SIZE(raw);
        check_count(expected, given)?;
        for index in 0..given {
            bind_value(
                py,
                db,
                stmt,
                index as c_int + 1,
                ffi::PyTuple_GET_ITEM(raw, index),
            )?;
        }
        return Ok(());
    }
    if ffi::PyList_CheckExact(raw) != 0 {
        let given = ffi::PyList_GET_SIZE(raw);
        check_count(expected, given)?;
        for index in 0..given {
            bind_value(
                py,
                db,
                stmt,
                index as c_int + 1,
                ffi::PyList_GET_ITEM(raw, index),
            )?;
        }
        return Ok(());
    }
    if let Ok(mapping) = params.cast::<PyDict>() {
        return bind_named(py, db, stmt, mapping, expected);
    }
    if params.is_instance_of::<PyString>() || ffi::PyBytes_Check(raw) != 0 {
        return Err(PyTypeError::new_err(
            "parameters must be a sequence or a mapping, not str or bytes",
        ));
    }
    let given = params.len()?;
    check_count(expected, given as ffi::Py_ssize_t)?;
    for index in 0..given {
        let value = params.get_item(index)?;
        bind_value(py, db, stmt, index as c_int + 1, value.as_ptr())?;
    }
    Ok(())
}

fn check_count(expected: c_int, given: ffi::Py_ssize_t) -> PyResult<()> {
    if given as i64 == expected as i64 {
        return Ok(());
    }
    Err(PyValueError::new_err(format!(
        "statement takes {expected} parameters, {given} given"
    )))
}

unsafe fn bind_named(
    py: Python<'_>,
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    mapping: &Bound<'_, PyDict>,
    expected: c_int,
) -> PyResult<()> {
    for index in 1..=expected {
        let name = sql::sqlite3_bind_parameter_name(stmt, index);
        if name.is_null() {
            return Err(PyValueError::new_err(
                "statement uses positional parameters, a mapping was given",
            ));
        }
        let name = CStr::from_ptr(name).to_string_lossy();
        let key = name.get(1..).unwrap_or_default();
        let Some(value) = mapping.get_item(key)? else {
            return Err(PyValueError::new_err(format!("missing parameter {name}")));
        };
        bind_value(py, db, stmt, index, value.as_ptr())?;
    }
    Ok(())
}

unsafe fn bind_value(
    py: Python<'_>,
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    index: c_int,
    value: *mut ffi::PyObject,
) -> PyResult<()> {
    let rc = if value == ffi::Py_None() {
        sql::sqlite3_bind_null(stmt, index)
    } else if ffi::PyLong_Check(value) != 0 {
        let mut overflow: c_int = 0;
        let number = ffi::PyLong_AsLongLongAndOverflow(value, &mut overflow);
        if overflow != 0 {
            return Err(PyOverflowError::new_err("integer does not fit in 64 bits"));
        }
        if number == -1 && !ffi::PyErr_Occurred().is_null() {
            return Err(PyErr::fetch(py));
        }
        sql::sqlite3_bind_int64(stmt, index, number)
    } else if ffi::PyFloat_CheckExact(value) != 0 {
        sql::sqlite3_bind_double(stmt, index, ffi::PyFloat_AS_DOUBLE(value))
    } else if ffi::PyUnicode_Check(value) != 0 {
        let mut length: ffi::Py_ssize_t = 0;
        let text = ffi::PyUnicode_AsUTF8AndSize(value, &mut length);
        if text.is_null() {
            return Err(PyErr::fetch(py));
        }
        sql::sqlite3_bind_text64(
            stmt,
            index,
            text,
            length as u64,
            sql::SQLITE_STATIC,
            sql::SQLITE_UTF8,
        )
    } else if ffi::PyBytes_Check(value) != 0 {
        sql::sqlite3_bind_blob64(
            stmt,
            index,
            ffi::PyBytes_AS_STRING(value).cast(),
            ffi::PyBytes_Size(value) as u64,
            sql::SQLITE_STATIC,
        )
    } else if ffi::PyFloat_Check(value) != 0 {
        let number = ffi::PyFloat_AsDouble(value);
        if number == -1.0 && !ffi::PyErr_Occurred().is_null() {
            return Err(PyErr::fetch(py));
        }
        sql::sqlite3_bind_double(stmt, index, number)
    } else if ffi::PyObject_CheckBuffer(value) != 0 {
        bind_buffer(py, stmt, index, value)?
    } else {
        let type_name = Bound::from_borrowed_ptr(py, value).get_type().name()?;
        return Err(PyTypeError::new_err(format!(
            "parameter {index} has unsupported type {type_name}"
        )));
    };
    if rc != sql::SQLITE_OK {
        return Err(sqlite_error(py, db.error(rc)));
    }
    Ok(())
}

unsafe fn bind_buffer(
    py: Python<'_>,
    stmt: *mut sql::sqlite3_stmt,
    index: c_int,
    value: *mut ffi::PyObject,
) -> PyResult<c_int> {
    let mut view: ffi::Py_buffer = std::mem::zeroed();
    if ffi::PyObject_GetBuffer(value, &mut view, ffi::PyBUF_SIMPLE) != 0 {
        return Err(PyErr::fetch(py));
    }
    let rc = sql::sqlite3_bind_blob64(
        stmt,
        index,
        view.buf,
        view.len as u64,
        sql::SQLITE_TRANSIENT,
    );
    ffi::PyBuffer_Release(&mut view);
    Ok(rc)
}

/// A new reference to column `index` of the current row, or null with a
/// Python error set.
///
/// # Safety
/// The caller holds the connection lock and `stmt` is positioned on a row.
#[inline(always)]
pub unsafe fn column(stmt: *mut sql::sqlite3_stmt, index: c_int) -> *mut ffi::PyObject {
    match sql::sqlite3_column_type(stmt, index) {
        sql::SQLITE_INTEGER => ffi::PyLong_FromLongLong(sql::sqlite3_column_int64(stmt, index)),
        sql::SQLITE_FLOAT => ffi::PyFloat_FromDouble(sql::sqlite3_column_double(stmt, index)),
        sql::SQLITE_TEXT => {
            let text = sql::sqlite3_column_text(stmt, index);
            let length = sql::sqlite3_column_bytes(stmt, index) as ffi::Py_ssize_t;
            if text.is_null() {
                return ffi::PyUnicode_FromStringAndSize(c"".as_ptr(), 0);
            }
            ffi::PyUnicode_FromStringAndSize(text.cast(), length)
        }
        sql::SQLITE_BLOB => {
            let blob = sql::sqlite3_column_blob(stmt, index);
            let length = sql::sqlite3_column_bytes(stmt, index) as ffi::Py_ssize_t;
            if blob.is_null() {
                return ffi::PyBytes_FromStringAndSize(ptr::null(), 0);
            }
            ffi::PyBytes_FromStringAndSize(blob.cast(), length)
        }
        _ => ffi::Py_NewRef(ffi::Py_None()),
    }
}

/// A new tuple holding the current row, or null with a Python error set.
///
/// # Safety
/// As for [`column`]; `columns` is the statement's column count.
#[inline(always)]
pub unsafe fn row(stmt: *mut sql::sqlite3_stmt, columns: c_int) -> *mut ffi::PyObject {
    let tuple = ffi::PyTuple_New(columns as ffi::Py_ssize_t);
    if tuple.is_null() {
        return tuple;
    }
    for index in 0..columns {
        let value = column(stmt, index);
        if value.is_null() {
            ffi::Py_DECREF(tuple);
            return value;
        }
        ffi::PyTuple_SET_ITEM(tuple, index as ffi::Py_ssize_t, value);
    }
    tuple
}
