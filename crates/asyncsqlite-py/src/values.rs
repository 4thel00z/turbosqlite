//! Owned SQLite values, so a job can run on the worker thread without the
//! interpreter: parameters are copied in on the loop thread, rows are copied
//! out on the worker and turned into Python objects back on the loop thread.

use std::ffi::{c_int, CStr};

use asyncsqlite_core::{ffi as sql, Database, Error};
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString};

use crate::exec::Kind;

pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(Box<[u8]>),
    Blob(Box<[u8]>),
}

pub enum Params {
    Empty,
    Positional(Vec<Value>),
    Named(Vec<(String, Value)>),
}

unsafe fn value(py: Python<'_>, object: *mut ffi::PyObject) -> PyResult<Value> {
    if object == ffi::Py_None() {
        return Ok(Value::Null);
    }
    if ffi::PyLong_Check(object) != 0 {
        let mut overflow: c_int = 0;
        let number = ffi::PyLong_AsLongLongAndOverflow(object, &mut overflow);
        if overflow != 0 {
            return Err(PyOverflowError::new_err("integer does not fit in 64 bits"));
        }
        if number == -1 && !ffi::PyErr_Occurred().is_null() {
            return Err(PyErr::fetch(py));
        }
        return Ok(Value::Integer(number));
    }
    if ffi::PyFloat_Check(object) != 0 {
        let number = ffi::PyFloat_AsDouble(object);
        if number == -1.0 && !ffi::PyErr_Occurred().is_null() {
            return Err(PyErr::fetch(py));
        }
        return Ok(Value::Real(number));
    }
    if ffi::PyUnicode_Check(object) != 0 {
        let mut length: ffi::Py_ssize_t = 0;
        let text = ffi::PyUnicode_AsUTF8AndSize(object, &mut length);
        if text.is_null() {
            return Err(PyErr::fetch(py));
        }
        let bytes = std::slice::from_raw_parts(text.cast::<u8>(), length as usize);
        return Ok(Value::Text(bytes.into()));
    }
    if ffi::PyBytes_Check(object) != 0 {
        let bytes = std::slice::from_raw_parts(
            ffi::PyBytes_AsString(object).cast::<u8>(),
            ffi::PyBytes_Size(object) as usize,
        );
        return Ok(Value::Blob(bytes.into()));
    }
    let bound = Bound::from_borrowed_ptr(py, object);
    if ffi::PyObject_CheckBuffer(object) != 0 {
        let view = py
            .import("builtins")?
            .getattr("bytes")?
            .call1((&bound,))?
            .extract::<Vec<u8>>()?;
        return Ok(Value::Blob(view.into_boxed_slice()));
    }
    let type_name = bound.get_type().name()?;
    Err(PyTypeError::new_err(format!(
        "parameter has unsupported type {type_name}"
    )))
}

/// Copies `params` into owned values.
pub fn extract(py: Python<'_>, params: Option<&Bound<'_, PyAny>>) -> PyResult<Params> {
    let Some(params) = params else {
        return Ok(Params::Empty);
    };
    if let Ok(mapping) = params.cast::<PyDict>() {
        let mut named = Vec::with_capacity(mapping.len());
        for (key, item) in mapping.iter() {
            // SAFETY: the item is a live object borrowed from the dict.
            named.push((key.extract::<String>()?, unsafe {
                value(py, item.as_ptr())?
            }));
        }
        return Ok(Params::Named(named));
    }
    if params.is_instance_of::<PyString>() || params.is_instance_of::<pyo3::types::PyBytes>() {
        return Err(PyTypeError::new_err(
            "parameters must be a sequence or a mapping, not str or bytes",
        ));
    }
    let mut positional = Vec::new();
    for item in params.try_iter()? {
        // SAFETY: the item is a live object owned by this loop.
        positional.push(unsafe { value(py, item?.as_ptr())? });
    }
    Ok(Params::Positional(positional))
}

unsafe fn bind_value(stmt: *mut sql::sqlite3_stmt, index: c_int, value: &Value) -> c_int {
    match value {
        Value::Null => sql::sqlite3_bind_null(stmt, index),
        Value::Integer(number) => sql::sqlite3_bind_int64(stmt, index, *number),
        Value::Real(number) => sql::sqlite3_bind_double(stmt, index, *number),
        Value::Text(text) => sql::sqlite3_bind_text64(
            stmt,
            index,
            text.as_ptr().cast(),
            text.len() as u64,
            sql::SQLITE_STATIC,
            sql::SQLITE_UTF8,
        ),
        Value::Blob(blob) => sql::sqlite3_bind_blob64(
            stmt,
            index,
            blob.as_ptr().cast(),
            blob.len() as u64,
            sql::SQLITE_STATIC,
        ),
    }
}

/// Binds `params`; the values must stay alive until the statement is reset.
///
/// # Safety
/// The caller holds the connection lock and `stmt` belongs to `db`.
pub unsafe fn bind(
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    params: &Params,
) -> Result<(), Error> {
    let expected = sql::sqlite3_bind_parameter_count(stmt);
    let misuse = |message: String| Error::new(sql::SQLITE_RANGE, message);
    match params {
        Params::Empty if expected == 0 => Ok(()),
        Params::Empty => Err(misuse(format!(
            "statement takes {expected} parameters, none given"
        ))),
        Params::Positional(values) => {
            if values.len() as i64 != expected as i64 {
                return Err(misuse(format!(
                    "statement takes {expected} parameters, {} given",
                    values.len()
                )));
            }
            for (index, value) in values.iter().enumerate() {
                let rc = bind_value(stmt, index as c_int + 1, value);
                if rc != sql::SQLITE_OK {
                    return Err(db.error(rc));
                }
            }
            Ok(())
        }
        Params::Named(values) => {
            for index in 1..=expected {
                let name = sql::sqlite3_bind_parameter_name(stmt, index);
                if name.is_null() {
                    return Err(misuse(
                        "statement uses positional parameters, a mapping was given".into(),
                    ));
                }
                let name = CStr::from_ptr(name).to_string_lossy();
                let key = name.get(1..).unwrap_or_default();
                let Some((_, value)) = values.iter().find(|(candidate, _)| candidate == key) else {
                    return Err(misuse(format!("missing parameter {name}")));
                };
                let rc = bind_value(stmt, index, value);
                if rc != sql::SQLITE_OK {
                    return Err(db.error(rc));
                }
            }
            Ok(())
        }
    }
}

unsafe fn column(stmt: *mut sql::sqlite3_stmt, index: c_int) -> Value {
    match sql::sqlite3_column_type(stmt, index) {
        sql::SQLITE_INTEGER => Value::Integer(sql::sqlite3_column_int64(stmt, index)),
        sql::SQLITE_FLOAT => Value::Real(sql::sqlite3_column_double(stmt, index)),
        sql::SQLITE_TEXT => {
            let text = sql::sqlite3_column_text(stmt, index);
            let length = sql::sqlite3_column_bytes(stmt, index) as usize;
            if text.is_null() {
                return Value::Text(Box::default());
            }
            Value::Text(std::slice::from_raw_parts(text, length).into())
        }
        sql::SQLITE_BLOB => {
            let blob = sql::sqlite3_column_blob(stmt, index);
            let length = sql::sqlite3_column_bytes(stmt, index) as usize;
            if blob.is_null() {
                return Value::Blob(Box::default());
            }
            Value::Blob(std::slice::from_raw_parts(blob.cast::<u8>(), length).into())
        }
        _ => Value::Null,
    }
}

/// A finished job's result, owned and free of Python objects.
pub enum Output {
    Nothing,
    Row(Vec<Value>),
    Scalar(Value),
    Rows { columns: usize, values: Vec<Value> },
    Changes(i64),
}

unsafe fn step(db: &Database, stmt: *mut sql::sqlite3_stmt) -> Result<bool, Error> {
    match sql::sqlite3_step(stmt) {
        sql::SQLITE_ROW => Ok(true),
        sql::SQLITE_DONE => Ok(false),
        rc => Err(db.error(rc)),
    }
}

unsafe fn collect(
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    kind: Kind,
) -> Result<Output, Error> {
    let columns = sql::sqlite3_column_count(stmt);
    match kind {
        Kind::One => Ok(match step(db, stmt)? {
            true => Output::Row((0..columns).map(|index| column(stmt, index)).collect()),
            false => Output::Nothing,
        }),
        Kind::Value => Ok(match step(db, stmt)? {
            true if columns > 0 => Output::Scalar(column(stmt, 0)),
            _ => Output::Nothing,
        }),
        Kind::All => {
            let mut values = Vec::new();
            while step(db, stmt)? {
                values.extend((0..columns).map(|index| column(stmt, index)));
            }
            Ok(Output::Rows {
                columns: columns as usize,
                values,
            })
        }
        Kind::Run => {
            while step(db, stmt)? {}
            Ok(Output::Changes(db.changes()))
        }
    }
}

/// Binds, runs and resets a statement without the interpreter.
///
/// # Safety
/// The caller holds the connection lock and `stmt` belongs to `db`.
pub unsafe fn run(
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    params: &Params,
    kind: Kind,
) -> Result<Output, Error> {
    let result = bind(db, stmt, params).and_then(|()| collect(db, stmt, kind));
    sql::sqlite3_reset(stmt);
    result
}

/// Runs the statement once per parameter set; the total changed rows.
///
/// # Safety
/// As for [`run`].
pub unsafe fn run_many(
    db: &Database,
    stmt: *mut sql::sqlite3_stmt,
    rows: &[Params],
) -> Result<Output, Error> {
    let mut total = 0;
    for params in rows {
        match run(db, stmt, params, Kind::Run)? {
            Output::Changes(count) => total += count,
            _ => {
                return Err(Error::new(
                    sql::SQLITE_MISUSE,
                    "unexpected statement output",
                ))
            }
        }
    }
    Ok(Output::Changes(total))
}

unsafe fn to_object(value: Value) -> *mut ffi::PyObject {
    match value {
        Value::Null => ffi::Py_NewRef(ffi::Py_None()),
        Value::Integer(number) => ffi::PyLong_FromLongLong(number),
        Value::Real(number) => ffi::PyFloat_FromDouble(number),
        Value::Text(text) => {
            ffi::PyUnicode_FromStringAndSize(text.as_ptr().cast(), text.len() as ffi::Py_ssize_t)
        }
        Value::Blob(blob) => {
            ffi::PyBytes_FromStringAndSize(blob.as_ptr().cast(), blob.len() as ffi::Py_ssize_t)
        }
    }
}

unsafe fn tuple(values: impl ExactSizeIterator<Item = Value>) -> *mut ffi::PyObject {
    let tuple = ffi::PyTuple_New(values.len() as ffi::Py_ssize_t);
    if tuple.is_null() {
        return tuple;
    }
    for (index, value) in values.enumerate() {
        let item = to_object(value);
        if item.is_null() {
            ffi::Py_DECREF(tuple);
            return item;
        }
        ffi::PyTuple_SET_ITEM(tuple, index as ffi::Py_ssize_t, item);
    }
    tuple
}

/// The Python object for a finished job's output.
pub fn into_python(py: Python<'_>, output: Output) -> PyResult<Py<PyAny>> {
    // SAFETY: the interpreter is attached; every pointer built here is checked
    // for null and owned exactly once.
    unsafe {
        let object = match output {
            Output::Nothing => return Ok(py.None()),
            Output::Changes(count) => return Ok(count.into_pyobject(py)?.into_any().unbind()),
            Output::Scalar(value) => to_object(value),
            Output::Row(values) => tuple(values.into_iter()),
            Output::Rows { columns, values } => rows(columns, values),
        };
        Bound::from_owned_ptr_or_err(py, object).map(Bound::unbind)
    }
}

unsafe fn rows(columns: usize, values: Vec<Value>) -> *mut ffi::PyObject {
    let count = values.len().checked_div(columns).unwrap_or(0);
    let list = ffi::PyList_New(count as ffi::Py_ssize_t);
    if list.is_null() {
        return list;
    }
    let mut values = values.into_iter();
    for index in 0..count {
        let row = tuple(values.by_ref().take(columns));
        if row.is_null() {
            ffi::Py_DECREF(list);
            return row;
        }
        ffi::PyList_SET_ITEM(list, index as ffi::Py_ssize_t, row);
    }
    list
}

pub fn parameter_error(error: &Error) -> Option<PyErr> {
    if error.code != sql::SQLITE_RANGE {
        return None;
    }
    Some(PyValueError::new_err(error.message.clone()))
}
