//! Rust traits behind SQLite's virtual table callbacks.

use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;

use crate::{ffi, Error, Result};

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl Value {
    /// # Safety
    /// `raw` is a protected value SQLite passed to the current callback.
    unsafe fn read(raw: *mut ffi::sqlite3_value) -> Self {
        match ffi::sqlite3_value_type(raw) {
            ffi::SQLITE_INTEGER => Self::Integer(ffi::sqlite3_value_int64(raw)),
            ffi::SQLITE_FLOAT => Self::Real(ffi::sqlite3_value_double(raw)),
            ffi::SQLITE_TEXT => {
                let text = ffi::sqlite3_value_text(raw);
                let length = usize::try_from(ffi::sqlite3_value_bytes(raw)).unwrap_or(0);
                if text.is_null() {
                    return Self::Text(String::new());
                }
                let bytes = std::slice::from_raw_parts(text, length).to_vec();
                String::from_utf8(bytes)
                    .map_or_else(|invalid| Self::Blob(invalid.into_bytes()), Self::Text)
            }
            ffi::SQLITE_BLOB => {
                let blob = ffi::sqlite3_value_blob(raw).cast::<u8>();
                let length = usize::try_from(ffi::sqlite3_value_bytes(raw)).unwrap_or(0);
                if blob.is_null() {
                    return Self::Blob(Vec::new());
                }
                Self::Blob(std::slice::from_raw_parts(blob, length).to_vec())
            }
            _ => Self::Null,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Cell<'a> {
    Null,
    Integer(i64),
    Real(f64),
    Text(&'a str),
    Blob(&'a [u8]),
}

impl Cell<'_> {
    /// # Safety
    /// `context` is the result context SQLite passed to the current xColumn call.
    unsafe fn emit(self, context: *mut ffi::sqlite3_context) {
        match self {
            Self::Null => ffi::sqlite3_result_null(context),
            Self::Integer(value) => ffi::sqlite3_result_int64(context, value),
            Self::Real(value) => ffi::sqlite3_result_double(context, value),
            Self::Text(text) => ffi::sqlite3_result_text64(
                context,
                text.as_ptr().cast(),
                text.len() as u64,
                ffi::SQLITE_TRANSIENT,
                ffi::SQLITE_UTF8,
            ),
            Self::Blob(blob) => ffi::sqlite3_result_blob64(
                context,
                blob.as_ptr().cast(),
                blob.len() as u64,
                ffi::SQLITE_TRANSIENT,
            ),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Constraint {
    pub index: usize,
    pub column: c_int,
    pub op: u8,
    pub usable: bool,
}

pub struct IndexInfo {
    raw: *mut ffi::sqlite3_index_info,
}

impl IndexInfo {
    pub fn constraints(&self) -> Vec<Constraint> {
        // SAFETY: SQLite passes a valid index info whose constraint array has
        // constraint_count entries for the duration of xBestIndex.
        unsafe {
            let info = &*self.raw;
            let count = usize::try_from(info.constraint_count).unwrap_or(0);
            if count == 0 || info.constraints.is_null() {
                return Vec::new();
            }
            std::slice::from_raw_parts(info.constraints, count)
                .iter()
                .enumerate()
                .map(|(index, raw)| Constraint {
                    index,
                    column: raw.column,
                    op: raw.op,
                    usable: raw.usable != 0,
                })
                .collect()
        }
    }

    pub fn binary_collation(&self, constraint: usize) -> bool {
        let Ok(index) = c_int::try_from(constraint) else {
            return false;
        };
        // SAFETY: called during xBestIndex with an index below constraint_count.
        let name = unsafe { ffi::sqlite3_vtab_collation(self.raw, index) };
        if name.is_null() {
            return true;
        }
        // SAFETY: SQLite returns a NUL-terminated collation name.
        unsafe { CStr::from_ptr(name) }
            .to_bytes()
            .eq_ignore_ascii_case(b"BINARY")
    }

    pub fn columns_used(&self) -> u64 {
        // SAFETY: the index info is valid for the duration of xBestIndex.
        unsafe { (*self.raw).columns_used }
    }

    pub fn use_constraint(&mut self, constraint: usize, argument: c_int, omit: bool) {
        // SAFETY: the usage array has one entry per constraint.
        unsafe {
            let usage = &mut *(*self.raw).constraint_usage.add(constraint);
            usage.argv_index = argument;
            usage.omit = u8::from(omit);
        }
    }

    pub fn set_plan(&mut self, plan: &str, cost: f64, rows: i64) -> Result<()> {
        let text = sqlite_string(plan)?;
        // SAFETY: the index info is valid; SQLite frees index_string with
        // sqlite3_free because free_index_string is set.
        unsafe {
            let info = &mut *self.raw;
            info.index_string = text;
            info.free_index_string = 1;
            info.estimated_cost = cost;
            info.estimated_rows = rows;
        }
        Ok(())
    }

    pub fn set_cost(&mut self, cost: f64, rows: i64) {
        // SAFETY: the index info is valid for the duration of xBestIndex.
        unsafe {
            let info = &mut *self.raw;
            info.estimated_cost = cost;
            info.estimated_rows = rows;
        }
    }
}

pub trait Table: Sized {
    type Cursor: Cursor<Table = Self>;

    /// Reads the module arguments and returns the table with its CREATE TABLE statement.
    fn connect(args: &[String]) -> Result<(Self, String)>;
    fn best_index(&self, info: &mut IndexInfo) -> Result<()>;
    fn open(&self) -> Self::Cursor;
}

pub trait Cursor {
    type Table;

    fn filter(&mut self, table: &Self::Table, plan: &str, args: Vec<Value>) -> Result<()>;
    fn next(&mut self) -> Result<()>;
    fn eof(&self) -> bool;
    fn column(&self, column: usize) -> Cell<'_>;
    fn rowid(&self) -> i64;
}

#[repr(C)]
struct TableBox<T> {
    base: ffi::sqlite3_vtab,
    table: T,
}

#[repr(C)]
struct CursorBox<C> {
    base: ffi::sqlite3_vtab_cursor,
    cursor: C,
}

/// A module table for `T` that also allows CREATE VIRTUAL TABLE; clear `create`
/// for a table-valued function only.
pub const fn module<T: Table>() -> ffi::sqlite3_module {
    ffi::sqlite3_module {
        version: 1,
        create: Some(connect::<T>),
        connect: Some(connect::<T>),
        best_index: Some(best_index::<T>),
        disconnect: Some(disconnect::<T>),
        destroy: Some(disconnect::<T>),
        open: Some(open::<T>),
        close: Some(close::<T>),
        filter: Some(filter::<T>),
        next: Some(next::<T>),
        eof: Some(eof::<T>),
        column: Some(column::<T>),
        rowid: Some(rowid::<T>),
        update: None,
        begin: None,
        sync: None,
        commit: None,
        rollback: None,
        find_function: None,
        rename: None,
        savepoint: None,
        release: None,
        rollback_to: None,
        shadow_name: None,
        integrity: None,
    }
}

/// Copies `text` into memory from sqlite3_malloc, as SQLite expects for strings it frees.
fn sqlite_string(text: &str) -> Result<*mut c_char> {
    let text = CString::new(text.replace('\0', " "))
        .map_err(|_| Error::new(ffi::SQLITE_MISUSE, "string contains a NUL byte"))?;
    // SAFETY: both strings are NUL-terminated; "%s" consumes exactly one argument.
    let copy = unsafe { ffi::sqlite3_mprintf(c"%s".as_ptr(), text.as_ptr()) };
    if copy.is_null() {
        return Err(Error::new(ffi::SQLITE_ERROR, "out of memory"));
    }
    Ok(copy)
}

fn caught<T>(body: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|_| {
        Err(Error::new(
            ffi::SQLITE_ERROR,
            "parquet: internal error while reading the file",
        ))
    })
}

/// # Safety
/// `slot` is null or points at a message pointer SQLite owns.
unsafe fn store_error(slot: *mut *mut c_char, error: &Error) -> c_int {
    if slot.is_null() {
        return error.code;
    }
    if !(*slot).is_null() {
        ffi::sqlite3_free((*slot).cast());
    }
    *slot = sqlite_string(&error.message).unwrap_or(ptr::null_mut());
    error.code
}

/// # Safety
/// `vtab` is a table this module created.
unsafe fn report(vtab: *mut ffi::sqlite3_vtab, outcome: Result<()>) -> c_int {
    let Err(error) = outcome else {
        return ffi::SQLITE_OK;
    };
    store_error(&mut (*vtab).error_message, &error)
}

/// # Safety
/// `vtab` was created by `connect::<T>`.
unsafe fn table<'a, T>(vtab: *mut ffi::sqlite3_vtab) -> &'a T {
    &(*vtab.cast::<TableBox<T>>()).table
}

/// # Safety
/// `cursor` was created by `open::<T>`.
unsafe fn cursor<'a, T: Table>(cursor: *mut ffi::sqlite3_vtab_cursor) -> &'a mut T::Cursor {
    &mut (*cursor.cast::<CursorBox<T::Cursor>>()).cursor
}

unsafe extern "C" fn connect<T: Table>(
    db: *mut ffi::sqlite3,
    _: *mut c_void,
    argc: c_int,
    argv: *const *const c_char,
    out: *mut *mut ffi::sqlite3_vtab,
    message: *mut *mut c_char,
) -> c_int {
    let outcome = caught(|| {
        let count = usize::try_from(argc).unwrap_or(0);
        let args: Vec<String> = (0..count)
            .map(|index| {
                // SAFETY: SQLite passes argc NUL-terminated argument strings.
                unsafe { CStr::from_ptr(*argv.add(index)) }
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        let (table, schema) = T::connect(&args)?;
        let schema = CString::new(schema)
            .map_err(|_| Error::new(ffi::SQLITE_ERROR, "column name contains a NUL byte"))?;
        // SAFETY: db is the connection running this xConnect; schema is NUL-terminated.
        let rc = unsafe { ffi::sqlite3_declare_vtab(db, schema.as_ptr()) };
        if rc != ffi::SQLITE_OK {
            // SAFETY: as above; errmsg returns a string owned by SQLite.
            let reason = unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(db)) };
            return Err(Error::new(rc, reason.to_string_lossy().into_owned()));
        }
        // SAFETY: called from xConnect, as sqlite3_vtab_config requires.
        unsafe { ffi::sqlite3_vtab_config(db, ffi::SQLITE_VTAB_DIRECTONLY) };
        Ok(table)
    });
    match outcome {
        Ok(table) => {
            let boxed = Box::new(TableBox {
                base: ffi::sqlite3_vtab {
                    module: ptr::null(),
                    references: 0,
                    error_message: ptr::null_mut(),
                },
                table,
            });
            *out = Box::into_raw(boxed).cast();
            ffi::SQLITE_OK
        }
        Err(error) => store_error(message, &error),
    }
}

unsafe extern "C" fn best_index<T: Table>(
    vtab: *mut ffi::sqlite3_vtab,
    info: *mut ffi::sqlite3_index_info,
) -> c_int {
    let outcome = caught(|| {
        let mut info = IndexInfo { raw: info };
        // SAFETY: vtab came from connect::<T>.
        unsafe { table::<T>(vtab) }.best_index(&mut info)
    });
    if let Err(error) = &outcome {
        if error.code == ffi::SQLITE_CONSTRAINT {
            return error.code;
        }
    }
    report(vtab, outcome)
}

unsafe extern "C" fn disconnect<T: Table>(vtab: *mut ffi::sqlite3_vtab) -> c_int {
    let boxed = Box::from_raw(vtab.cast::<TableBox<T>>());
    if !boxed.base.error_message.is_null() {
        ffi::sqlite3_free(boxed.base.error_message.cast());
    }
    let dropped = caught(|| {
        drop(boxed);
        Ok(())
    });
    dropped.map_or_else(|error| error.code, |()| ffi::SQLITE_OK)
}

unsafe extern "C" fn open<T: Table>(
    vtab: *mut ffi::sqlite3_vtab,
    out: *mut *mut ffi::sqlite3_vtab_cursor,
) -> c_int {
    let outcome = caught(|| {
        // SAFETY: vtab came from connect::<T>.
        Ok(unsafe { table::<T>(vtab) }.open())
    });
    match outcome {
        Ok(cursor) => {
            let boxed = Box::new(CursorBox {
                base: ffi::sqlite3_vtab_cursor {
                    vtab: ptr::null_mut(),
                },
                cursor,
            });
            *out = Box::into_raw(boxed).cast();
            ffi::SQLITE_OK
        }
        Err(error) => report(vtab, Err(error)),
    }
}

unsafe extern "C" fn close<T: Table>(raw: *mut ffi::sqlite3_vtab_cursor) -> c_int {
    let boxed = Box::from_raw(raw.cast::<CursorBox<T::Cursor>>());
    let dropped = caught(|| {
        drop(boxed);
        Ok(())
    });
    dropped.map_or_else(|error| error.code, |()| ffi::SQLITE_OK)
}

/// # Safety
/// `text` is null or a NUL-terminated string.
unsafe fn owned_text(text: *const c_char) -> String {
    if text.is_null() {
        return String::new();
    }
    CStr::from_ptr(text).to_string_lossy().into_owned()
}

unsafe extern "C" fn filter<T: Table>(
    raw: *mut ffi::sqlite3_vtab_cursor,
    _: c_int,
    plan: *const c_char,
    argc: c_int,
    argv: *mut *mut ffi::sqlite3_value,
) -> c_int {
    let vtab = (*raw).vtab;
    let outcome = caught(|| {
        // SAFETY: idxStr is null or the NUL-terminated string set in xBestIndex.
        let plan = unsafe { owned_text(plan) };
        let count = usize::try_from(argc).unwrap_or(0);
        // SAFETY: SQLite passes argc protected values.
        let args = (0..count)
            .map(|index| unsafe { Value::read(*argv.add(index)) })
            .collect();
        // SAFETY: raw came from open::<T> on vtab, which came from connect::<T>.
        let (cursor, table) = unsafe { (cursor::<T>(raw), table::<T>(vtab)) };
        cursor.filter(table, &plan, args)
    });
    report(vtab, outcome)
}

unsafe extern "C" fn next<T: Table>(raw: *mut ffi::sqlite3_vtab_cursor) -> c_int {
    let vtab = (*raw).vtab;
    // SAFETY: raw came from open::<T>.
    let outcome = caught(|| unsafe { cursor::<T>(raw) }.next());
    report(vtab, outcome)
}

unsafe extern "C" fn eof<T: Table>(raw: *mut ffi::sqlite3_vtab_cursor) -> c_int {
    // SAFETY: raw came from open::<T>.
    let done = caught(|| Ok(unsafe { cursor::<T>(raw) }.eof()));
    c_int::from(done.unwrap_or(true))
}

unsafe extern "C" fn column<T: Table>(
    raw: *mut ffi::sqlite3_vtab_cursor,
    context: *mut ffi::sqlite3_context,
    index: c_int,
) -> c_int {
    let vtab = (*raw).vtab;
    let outcome = caught(|| {
        let index = usize::try_from(index).unwrap_or(usize::MAX);
        // SAFETY: raw came from open::<T>; context belongs to this xColumn call.
        unsafe { cursor::<T>(raw).column(index).emit(context) };
        Ok(())
    });
    report(vtab, outcome)
}

unsafe extern "C" fn rowid<T: Table>(raw: *mut ffi::sqlite3_vtab_cursor, out: *mut i64) -> c_int {
    let vtab = (*raw).vtab;
    // SAFETY: raw came from open::<T>.
    let outcome = caught(|| Ok(unsafe { cursor::<T>(raw) }.rowid()));
    match outcome {
        Ok(value) => {
            *out = value;
            ffi::SQLITE_OK
        }
        Err(error) => report(vtab, Err(error)),
    }
}
