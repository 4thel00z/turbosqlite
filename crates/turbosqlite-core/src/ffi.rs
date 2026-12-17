//! Declarations for the parts of the SQLite C API this crate calls.

use std::ffi::{c_char, c_int, c_void};

#[repr(C)]
pub struct sqlite3 {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct sqlite3_stmt {
    opaque: [u8; 0],
}

pub const SQLITE_OK: c_int = 0;
pub const SQLITE_ERROR: c_int = 1;
pub const SQLITE_BUSY: c_int = 5;
pub const SQLITE_LOCKED: c_int = 6;
pub const SQLITE_INTERRUPT: c_int = 9;
pub const SQLITE_IOERR: c_int = 10;
pub const SQLITE_NOTFOUND: c_int = 12;
pub const SQLITE_CANTOPEN: c_int = 14;
pub const SQLITE_CONSTRAINT: c_int = 19;
pub const SQLITE_MISUSE: c_int = 21;
pub const SQLITE_RANGE: c_int = 25;
pub const SQLITE_ROW: c_int = 100;
pub const SQLITE_DONE: c_int = 101;
pub const SQLITE_IOERR_SHORT_READ: c_int = SQLITE_IOERR | (2 << 8);
pub const SQLITE_IOERR_WRITE: c_int = SQLITE_IOERR | (3 << 8);

pub const SQLITE_INTEGER: c_int = 1;
pub const SQLITE_FLOAT: c_int = 2;
pub const SQLITE_TEXT: c_int = 3;
pub const SQLITE_BLOB: c_int = 4;
pub const SQLITE_NULL: c_int = 5;

pub const SQLITE_OPEN_READONLY: c_int = 0x0000_0001;
pub const SQLITE_OPEN_READWRITE: c_int = 0x0000_0002;
pub const SQLITE_OPEN_CREATE: c_int = 0x0000_0004;
pub const SQLITE_OPEN_URI: c_int = 0x0000_0040;
pub const SQLITE_OPEN_MEMORY: c_int = 0x0000_0080;
pub const SQLITE_OPEN_MAIN_DB: c_int = 0x0000_0100;
pub const SQLITE_OPEN_NOMUTEX: c_int = 0x0000_8000;
pub const SQLITE_OPEN_EXRESCODE: c_int = 0x0200_0000;

pub const SQLITE_PREPARE_PERSISTENT: u32 = 0x01;

/// The destructor argument of the bind calls, as SQLite's two sentinels.
pub type Destructor = isize;
pub const SQLITE_STATIC: Destructor = 0;
pub const SQLITE_TRANSIENT: Destructor = -1;

pub const SQLITE_FCNTL_COMMIT_PHASETWO: c_int = 22;
pub const SQLITE_IOCAP_POWERSAFE_OVERWRITE: c_int = 0x0000_1000;

#[repr(C)]
pub struct sqlite3_file {
    pub methods: *const sqlite3_io_methods,
}

type FileCall<A, R = c_int> = Option<unsafe extern "C" fn(*mut sqlite3_file, A) -> R>;

/// Version 1 of the file method table; later slots stay empty.
#[repr(C)]
pub struct sqlite3_io_methods {
    pub version: c_int,
    pub close: Option<unsafe extern "C" fn(*mut sqlite3_file) -> c_int>,
    pub read: Option<unsafe extern "C" fn(*mut sqlite3_file, *mut c_void, c_int, i64) -> c_int>,
    pub write: Option<unsafe extern "C" fn(*mut sqlite3_file, *const c_void, c_int, i64) -> c_int>,
    pub truncate: FileCall<i64>,
    pub sync: FileCall<c_int>,
    pub file_size: FileCall<*mut i64>,
    pub lock: FileCall<c_int>,
    pub unlock: FileCall<c_int>,
    pub check_reserved_lock: FileCall<*mut c_int>,
    pub file_control: Option<unsafe extern "C" fn(*mut sqlite3_file, c_int, *mut c_void) -> c_int>,
    pub sector_size: Option<unsafe extern "C" fn(*mut sqlite3_file) -> c_int>,
    pub device_characteristics: Option<unsafe extern "C" fn(*mut sqlite3_file) -> c_int>,
    pub later: [*const c_void; 6],
}

// SAFETY: the table holds only function pointers and null slots.
unsafe impl Sync for sqlite3_io_methods {}

pub type OpenFile = unsafe extern "C" fn(
    *mut sqlite3_vfs,
    *const c_char,
    *mut sqlite3_file,
    c_int,
    *mut c_int,
) -> c_int;

/// A VFS object; slots this crate never calls are opaque pointers copied as is.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct sqlite3_vfs {
    pub version: c_int,
    pub os_file_size: c_int,
    pub max_pathname: c_int,
    pub next: *mut sqlite3_vfs,
    pub name: *const c_char,
    pub app_data: *mut c_void,
    pub open: Option<OpenFile>,
    pub rest: [*const c_void; 15],
}

pub type ProgressHandler = Option<unsafe extern "C" fn(*mut c_void) -> c_int>;
pub type BusyHandler = Option<unsafe extern "C" fn(*mut c_void, c_int) -> c_int>;

extern "C" {
    pub fn sqlite3_open_v2(
        filename: *const c_char,
        db: *mut *mut sqlite3,
        flags: c_int,
        vfs: *const c_char,
    ) -> c_int;
    pub fn sqlite3_close_v2(db: *mut sqlite3) -> c_int;
    pub fn sqlite3_exec(
        db: *mut sqlite3,
        sql: *const c_char,
        callback: *const c_void,
        arg: *mut c_void,
        errmsg: *mut *mut c_char,
    ) -> c_int;
    pub fn sqlite3_free(ptr: *mut c_void);
    pub fn sqlite3_vector_init(
        db: *mut sqlite3,
        errmsg: *mut *mut c_char,
        api: *const c_void,
    ) -> c_int;
    pub fn sqlite3_errmsg(db: *mut sqlite3) -> *const c_char;
    pub fn sqlite3_errstr(code: c_int) -> *const c_char;
    pub fn sqlite3_extended_errcode(db: *mut sqlite3) -> c_int;
    pub fn sqlite3_changes64(db: *mut sqlite3) -> i64;
    pub fn sqlite3_total_changes64(db: *mut sqlite3) -> i64;
    pub fn sqlite3_last_insert_rowid(db: *mut sqlite3) -> i64;
    pub fn sqlite3_get_autocommit(db: *mut sqlite3) -> c_int;
    pub fn sqlite3_interrupt(db: *mut sqlite3);
    pub fn sqlite3_progress_handler(
        db: *mut sqlite3,
        instructions: c_int,
        handler: ProgressHandler,
        arg: *mut c_void,
    );
    pub fn sqlite3_busy_timeout(db: *mut sqlite3, ms: c_int) -> c_int;
    pub fn sqlite3_busy_handler(db: *mut sqlite3, handler: BusyHandler, arg: *mut c_void) -> c_int;
    pub fn sqlite3_libversion() -> *const c_char;
    pub fn sqlite3_vfs_find(name: *const c_char) -> *mut sqlite3_vfs;
    pub fn sqlite3_vfs_register(vfs: *mut sqlite3_vfs, make_default: c_int) -> c_int;
    pub fn sqlite3_uri_parameter(filename: *const c_char, param: *const c_char) -> *const c_char;

    pub fn sqlite3_prepare_v3(
        db: *mut sqlite3,
        sql: *const c_char,
        bytes: c_int,
        flags: u32,
        stmt: *mut *mut sqlite3_stmt,
        tail: *mut *const c_char,
    ) -> c_int;
    pub fn sqlite3_finalize(stmt: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_step(stmt: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_reset(stmt: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_clear_bindings(stmt: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_stmt_readonly(stmt: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_db_handle(stmt: *mut sqlite3_stmt) -> *mut sqlite3;

    pub fn sqlite3_bind_parameter_count(stmt: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_bind_parameter_name(stmt: *mut sqlite3_stmt, index: c_int) -> *const c_char;
    pub fn sqlite3_bind_null(stmt: *mut sqlite3_stmt, index: c_int) -> c_int;
    pub fn sqlite3_bind_int64(stmt: *mut sqlite3_stmt, index: c_int, value: i64) -> c_int;
    pub fn sqlite3_bind_double(stmt: *mut sqlite3_stmt, index: c_int, value: f64) -> c_int;
    pub fn sqlite3_bind_text64(
        stmt: *mut sqlite3_stmt,
        index: c_int,
        text: *const c_char,
        bytes: u64,
        destructor: Destructor,
        encoding: u8,
    ) -> c_int;
    pub fn sqlite3_bind_blob64(
        stmt: *mut sqlite3_stmt,
        index: c_int,
        blob: *const c_void,
        bytes: u64,
        destructor: Destructor,
    ) -> c_int;

    pub fn sqlite3_column_count(stmt: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_column_name(stmt: *mut sqlite3_stmt, index: c_int) -> *const c_char;
    pub fn sqlite3_column_type(stmt: *mut sqlite3_stmt, index: c_int) -> c_int;
    pub fn sqlite3_column_int64(stmt: *mut sqlite3_stmt, index: c_int) -> i64;
    pub fn sqlite3_column_double(stmt: *mut sqlite3_stmt, index: c_int) -> f64;
    pub fn sqlite3_column_text(stmt: *mut sqlite3_stmt, index: c_int) -> *const u8;
    pub fn sqlite3_column_blob(stmt: *mut sqlite3_stmt, index: c_int) -> *const c_void;
    pub fn sqlite3_column_bytes(stmt: *mut sqlite3_stmt, index: c_int) -> c_int;
}

pub const SQLITE_UTF8: u8 = 1;

pub const SQLITE_INDEX_CONSTRAINT_EQ: u8 = 2;
pub const SQLITE_INDEX_CONSTRAINT_GT: u8 = 4;
pub const SQLITE_INDEX_CONSTRAINT_LE: u8 = 8;
pub const SQLITE_INDEX_CONSTRAINT_LT: u8 = 16;
pub const SQLITE_INDEX_CONSTRAINT_GE: u8 = 32;
pub const SQLITE_VTAB_DIRECTONLY: c_int = 3;

#[repr(C)]
pub struct sqlite3_value {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct sqlite3_context {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct sqlite3_vtab {
    pub module: *const sqlite3_module,
    pub references: c_int,
    pub error_message: *mut c_char,
}

#[repr(C)]
pub struct sqlite3_vtab_cursor {
    pub vtab: *mut sqlite3_vtab,
}

#[repr(C)]
pub struct sqlite3_index_constraint {
    pub column: c_int,
    pub op: u8,
    pub usable: u8,
    pub term_offset: c_int,
}

#[repr(C)]
pub struct sqlite3_index_orderby {
    pub column: c_int,
    pub desc: u8,
}

#[repr(C)]
pub struct sqlite3_index_constraint_usage {
    pub argv_index: c_int,
    pub omit: u8,
}

#[repr(C)]
pub struct sqlite3_index_info {
    pub constraint_count: c_int,
    pub constraints: *const sqlite3_index_constraint,
    pub order_by_count: c_int,
    pub order_by: *const sqlite3_index_orderby,
    pub constraint_usage: *mut sqlite3_index_constraint_usage,
    pub index_number: c_int,
    pub index_string: *mut c_char,
    pub free_index_string: c_int,
    pub order_by_consumed: c_int,
    pub estimated_cost: f64,
    pub estimated_rows: i64,
    pub index_flags: c_int,
    pub columns_used: u64,
}

pub type VtabConnect = unsafe extern "C" fn(
    *mut sqlite3,
    *mut c_void,
    c_int,
    *const *const c_char,
    *mut *mut sqlite3_vtab,
    *mut *mut c_char,
) -> c_int;

type VtabCall = Option<unsafe extern "C" fn(*mut sqlite3_vtab) -> c_int>;
type CursorCall = Option<unsafe extern "C" fn(*mut sqlite3_vtab_cursor) -> c_int>;

/// Version 1 of the module table; the later slots are declared so the layout
/// matches sqlite3.h, and stay empty.
#[repr(C)]
pub struct sqlite3_module {
    pub version: c_int,
    pub create: Option<VtabConnect>,
    pub connect: Option<VtabConnect>,
    pub best_index:
        Option<unsafe extern "C" fn(*mut sqlite3_vtab, *mut sqlite3_index_info) -> c_int>,
    pub disconnect: VtabCall,
    pub destroy: VtabCall,
    pub open:
        Option<unsafe extern "C" fn(*mut sqlite3_vtab, *mut *mut sqlite3_vtab_cursor) -> c_int>,
    pub close: CursorCall,
    pub filter: Option<
        unsafe extern "C" fn(
            *mut sqlite3_vtab_cursor,
            c_int,
            *const c_char,
            c_int,
            *mut *mut sqlite3_value,
        ) -> c_int,
    >,
    pub next: CursorCall,
    pub eof: CursorCall,
    pub column: Option<
        unsafe extern "C" fn(*mut sqlite3_vtab_cursor, *mut sqlite3_context, c_int) -> c_int,
    >,
    pub rowid: Option<unsafe extern "C" fn(*mut sqlite3_vtab_cursor, *mut i64) -> c_int>,
    pub update: Option<unsafe extern "C" fn()>,
    pub begin: VtabCall,
    pub sync: VtabCall,
    pub commit: VtabCall,
    pub rollback: VtabCall,
    pub find_function: Option<unsafe extern "C" fn()>,
    pub rename: Option<unsafe extern "C" fn()>,
    pub savepoint: Option<unsafe extern "C" fn()>,
    pub release: Option<unsafe extern "C" fn()>,
    pub rollback_to: Option<unsafe extern "C" fn()>,
    pub shadow_name: Option<unsafe extern "C" fn()>,
    pub integrity: Option<unsafe extern "C" fn()>,
}

// SAFETY: the table holds only function pointers and null slots.
unsafe impl Sync for sqlite3_module {}

extern "C" {
    pub fn sqlite3_create_module_v2(
        db: *mut sqlite3,
        name: *const c_char,
        module: *const sqlite3_module,
        client_data: *mut c_void,
        destroy: Option<unsafe extern "C" fn(*mut c_void)>,
    ) -> c_int;
    pub fn sqlite3_declare_vtab(db: *mut sqlite3, sql: *const c_char) -> c_int;
    pub fn sqlite3_vtab_config(db: *mut sqlite3, op: c_int, ...) -> c_int;
    pub fn sqlite3_vtab_collation(
        info: *mut sqlite3_index_info,
        constraint: c_int,
    ) -> *const c_char;
    pub fn sqlite3_mprintf(format: *const c_char, ...) -> *mut c_char;

    pub fn sqlite3_value_type(value: *mut sqlite3_value) -> c_int;
    pub fn sqlite3_value_int64(value: *mut sqlite3_value) -> i64;
    pub fn sqlite3_value_double(value: *mut sqlite3_value) -> f64;
    pub fn sqlite3_value_text(value: *mut sqlite3_value) -> *const u8;
    pub fn sqlite3_value_blob(value: *mut sqlite3_value) -> *const c_void;
    pub fn sqlite3_value_bytes(value: *mut sqlite3_value) -> c_int;

    pub fn sqlite3_result_null(context: *mut sqlite3_context);
    pub fn sqlite3_result_int64(context: *mut sqlite3_context, value: i64);
    pub fn sqlite3_result_double(context: *mut sqlite3_context, value: f64);
    pub fn sqlite3_result_text64(
        context: *mut sqlite3_context,
        text: *const c_char,
        bytes: u64,
        destructor: Destructor,
        encoding: u8,
    );
    pub fn sqlite3_result_blob64(
        context: *mut sqlite3_context,
        blob: *const c_void,
        bytes: u64,
        destructor: Destructor,
    );
}
