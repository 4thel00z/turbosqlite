//! SQLite compiled with tuned flags, and owned handles for connections and statements.

#![allow(non_camel_case_types)]

pub mod ffi;
#[cfg(feature = "parquet")]
mod parquet;
pub mod ram;

use std::ffi::{c_int, CStr, CString};
use std::fmt;
use std::ptr::{self, NonNull};

#[derive(Debug, Clone)]
pub struct Error {
    pub code: c_int,
    pub message: String,
}

impl Error {
    pub fn new(code: c_int, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn primary_code(&self) -> c_int {
        self.code & 0xff
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (code {})", self.message, self.code)
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

pub fn version() -> &'static str {
    // SAFETY: sqlite3_libversion returns a static NUL-terminated string.
    let raw = unsafe { CStr::from_ptr(ffi::sqlite3_libversion()) };
    raw.to_str().unwrap_or("unknown")
}

fn c_string(text: &str) -> Result<CString> {
    CString::new(text).map_err(|_| Error::new(ffi::SQLITE_MISUSE, "string contains a NUL byte"))
}

/// An open connection. Not thread-safe by itself: SQLite runs in multi-thread
/// mode, so callers serialize every use of a connection and its statements.
pub struct Database {
    raw: NonNull<ffi::sqlite3>,
}

// SAFETY: in SQLITE_THREADSAFE=2 a connection may move between threads as long
// as no two threads use it at the same time; owners guarantee that with a lock.
unsafe impl Send for Database {}

impl Database {
    const FLAGS: c_int = ffi::SQLITE_OPEN_READWRITE
        | ffi::SQLITE_OPEN_CREATE
        | ffi::SQLITE_OPEN_URI
        | ffi::SQLITE_OPEN_NOMUTEX
        | ffi::SQLITE_OPEN_EXRESCODE;

    pub fn open(path: &str) -> Result<Self> {
        Self::open_with_flags(path, Self::FLAGS)
    }

    /// Opens `path` through the VFS named `vfs`, or the default one.
    pub fn open_in(path: &str, vfs: Option<&CStr>) -> Result<Self> {
        Self::open_with(path, Self::FLAGS, vfs)
    }

    pub fn open_with_flags(path: &str, flags: c_int) -> Result<Self> {
        Self::open_with(path, flags, None)
    }

    fn open_with(path: &str, flags: c_int, vfs: Option<&CStr>) -> Result<Self> {
        let path = c_string(path)?;
        let vfs = vfs.map_or(ptr::null(), CStr::as_ptr);
        let mut raw = ptr::null_mut();
        // SAFETY: path and vfs are NUL-terminated or null; raw is a valid out-pointer.
        let rc = unsafe { ffi::sqlite3_open_v2(path.as_ptr(), &mut raw, flags, vfs) };
        let Some(handle) = NonNull::new(raw) else {
            return Err(Error::new(rc, "out of memory opening the database"));
        };
        let db = Self { raw: handle };
        if rc != ffi::SQLITE_OK {
            return Err(db.error(rc));
        }
        // SAFETY: the handle is open; sqlite-vector is compiled with SQLITE_CORE, so it
        // ignores the API routines pointer and leaves the error message out-pointer unset.
        let rc = unsafe { ffi::sqlite3_vector_init(db.raw(), ptr::null_mut(), ptr::null()) };
        if rc != ffi::SQLITE_OK {
            return Err(db.error(rc));
        }
        #[cfg(feature = "parquet")]
        {
            let rc = parquet::register(db.raw());
            if rc != ffi::SQLITE_OK {
                return Err(db.error(rc));
            }
        }
        Ok(db)
    }

    pub fn raw(&self) -> *mut ffi::sqlite3 {
        self.raw.as_ptr()
    }

    pub fn error(&self, rc: c_int) -> Error {
        // SAFETY: the handle is open; errmsg returns a string owned by SQLite.
        let (code, message) = unsafe {
            let code = ffi::sqlite3_extended_errcode(self.raw());
            let message = CStr::from_ptr(ffi::sqlite3_errmsg(self.raw()));
            (code, message.to_string_lossy().into_owned())
        };
        let code = if code & 0xff == rc & 0xff { code } else { rc };
        Error::new(code, message)
    }

    pub fn exec(&self, sql: &str) -> Result<()> {
        let sql = c_string(sql)?;
        let mut message = ptr::null_mut();
        // SAFETY: sql is NUL-terminated; SQLite allocates the error message.
        let rc = unsafe {
            ffi::sqlite3_exec(
                self.raw(),
                sql.as_ptr(),
                ptr::null(),
                ptr::null_mut(),
                &mut message,
            )
        };
        if rc == ffi::SQLITE_OK {
            return Ok(());
        }
        let mut error = self.error(rc);
        if !message.is_null() {
            // SAFETY: message came from sqlite3_exec and is freed exactly once.
            unsafe {
                error.message = CStr::from_ptr(message).to_string_lossy().into_owned();
                ffi::sqlite3_free(message.cast());
            }
        }
        Err(error)
    }

    pub fn prepare(&self, sql: &str) -> Result<Statement> {
        let mut raw = ptr::null_mut();
        let mut tail = ptr::null();
        let length = c_int::try_from(sql.len())
            .map_err(|_| Error::new(ffi::SQLITE_MISUSE, "statement too long"))?;
        // SAFETY: sql points at `length` bytes; prepare_v3 does not need NUL termination.
        let rc = unsafe {
            ffi::sqlite3_prepare_v3(
                self.raw(),
                sql.as_ptr().cast(),
                length,
                ffi::SQLITE_PREPARE_PERSISTENT,
                &mut raw,
                &mut tail,
            )
        };
        if rc != ffi::SQLITE_OK {
            return Err(self.error(rc));
        }
        let Some(handle) = NonNull::new(raw) else {
            return Err(Error::new(
                ffi::SQLITE_MISUSE,
                "no SQL statement in the input",
            ));
        };
        let statement = Statement { raw: handle };
        let consumed = (tail as usize).saturating_sub(sql.as_ptr() as usize);
        if !sql[consumed.min(sql.len())..]
            .trim()
            .trim_matches(';')
            .trim()
            .is_empty()
        {
            // SAFETY: the statement was just prepared and is not shared.
            unsafe { statement.finalize() };
            return Err(Error::new(
                ffi::SQLITE_MISUSE,
                "prepare takes one statement; use execute for scripts",
            ));
        }
        Ok(statement)
    }

    pub fn changes(&self) -> i64 {
        // SAFETY: the handle is open.
        unsafe { ffi::sqlite3_changes64(self.raw()) }
    }

    pub fn total_changes(&self) -> i64 {
        // SAFETY: the handle is open.
        unsafe { ffi::sqlite3_total_changes64(self.raw()) }
    }

    pub fn last_insert_rowid(&self) -> i64 {
        // SAFETY: the handle is open.
        unsafe { ffi::sqlite3_last_insert_rowid(self.raw()) }
    }

    pub fn in_transaction(&self) -> bool {
        // SAFETY: the handle is open.
        unsafe { ffi::sqlite3_get_autocommit(self.raw()) == 0 }
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        // SAFETY: close_v2 defers the close until every statement is finalized.
        unsafe { ffi::sqlite3_close_v2(self.raw()) };
    }
}

/// A prepared statement. It is finalized explicitly, under the same
/// serialization its connection needs, never on drop.
pub struct Statement {
    raw: NonNull<ffi::sqlite3_stmt>,
}

// SAFETY: see Database; statements are used only while their connection's
// owner serializes access.
unsafe impl Send for Statement {}
unsafe impl Sync for Statement {}

impl Statement {
    pub fn raw(&self) -> *mut ffi::sqlite3_stmt {
        self.raw.as_ptr()
    }

    /// # Safety
    /// The caller has exclusive access to the statement's connection and
    /// never uses this statement again.
    pub unsafe fn finalize(&self) {
        ffi::sqlite3_finalize(self.raw());
    }

    /// # Safety
    /// The caller has exclusive access to the statement's connection.
    pub unsafe fn readonly(&self) -> bool {
        ffi::sqlite3_stmt_readonly(self.raw()) != 0
    }
}
