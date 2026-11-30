//! The `turbosqlite-ram` VFS. A main database opened with the
//! `turbosqlite_store` URI parameter reads and writes a [`Store`]; every
//! other file goes to the default VFS unchanged.

use std::ffi::{c_char, c_int, c_void, CStr};
use std::ptr;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use super::Store;
use crate::ffi::{self, sqlite3_file, sqlite3_io_methods, sqlite3_vfs};
use crate::{Error, Result};

pub const NAME: &CStr = c"turbosqlite-ram";
const PARAMETER: &CStr = c"turbosqlite_store";
const SECTOR_SIZE: c_int = 4096;

static ROOT: AtomicPtr<sqlite3_vfs> = AtomicPtr::new(ptr::null_mut());
static STAGED: Mutex<Vec<(u64, Arc<Store>)>> = parking_lot::const_mutex(Vec::new());
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[repr(C)]
struct RamFile {
    base: sqlite3_file,
    store: *const Store,
}

static METHODS: sqlite3_io_methods = sqlite3_io_methods {
    version: 1,
    close: Some(close),
    read: Some(read),
    write: Some(write),
    truncate: Some(truncate),
    sync: Some(sync),
    file_size: Some(file_size),
    lock: Some(lock),
    unlock: Some(lock),
    check_reserved_lock: Some(check_reserved_lock),
    file_control: Some(file_control),
    sector_size: Some(sector_size),
    device_characteristics: Some(device_characteristics),
    later: [ptr::null(); 6],
};

/// Registers the VFS once per process.
pub fn register() -> Result<()> {
    static REGISTERED: OnceLock<c_int> = OnceLock::new();
    let rc = *REGISTERED.get_or_init(|| {
        // SAFETY: a null name asks for the default VFS, which lives forever.
        let root = unsafe { ffi::sqlite3_vfs_find(ptr::null()) };
        if root.is_null() {
            return ffi::SQLITE_ERROR;
        }
        ROOT.store(root, Ordering::Release);
        // SAFETY: `root` points at a registered VFS; copying it keeps every
        // slot this VFS delegates.
        let mut vfs = unsafe { *root };
        vfs.name = NAME.as_ptr();
        vfs.next = ptr::null_mut();
        vfs.open = Some(open);
        vfs.os_file_size = vfs.os_file_size.max(size_of::<RamFile>() as c_int);
        // SAFETY: the leaked VFS lives for the rest of the process.
        unsafe { ffi::sqlite3_vfs_register(Box::leak(Box::new(vfs)), 0) }
    });
    if rc == ffi::SQLITE_OK {
        return Ok(());
    }
    Err(Error::new(rc, "registering the RAM VFS failed"))
}

/// Parks `store` for the next open that names `id`.
pub fn stage(store: Arc<Store>) -> u64 {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    STAGED.lock().push((id, store));
    id
}

pub fn unstage(id: u64) {
    STAGED.lock().retain(|(staged, _)| *staged != id);
}

fn take(id: u64) -> Option<Arc<Store>> {
    let mut staged = STAGED.lock();
    let index = staged.iter().position(|(staged, _)| *staged == id)?;
    Some(staged.swap_remove(index).1)
}

/// The URI that opens `path` through this VFS with the staged store `id`.
pub fn uri(path: &str, id: u64) -> String {
    let escaped = path
        .chars()
        .map(|c| match c {
            '%' => "%25".to_owned(),
            '?' => "%3f".to_owned(),
            '#' => "%23".to_owned(),
            c => c.to_string(),
        })
        .collect::<String>();
    format!("file:{escaped}?{}={id}", PARAMETER.to_string_lossy())
}

unsafe fn staged_id(name: *const c_char) -> Option<u64> {
    if name.is_null() {
        return None;
    }
    let value = ffi::sqlite3_uri_parameter(name, PARAMETER.as_ptr());
    if value.is_null() {
        return None;
    }
    CStr::from_ptr(value).to_str().ok()?.parse().ok()
}

unsafe extern "C" fn open(
    _: *mut sqlite3_vfs,
    name: *const c_char,
    file: *mut sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let main = flags & ffi::SQLITE_OPEN_MAIN_DB != 0;
    let Some(id) = staged_id(name).filter(|_| main) else {
        let root = ROOT.load(Ordering::Acquire);
        let Some(open_root) = (*root).open else {
            return ffi::SQLITE_CANTOPEN;
        };
        return open_root(root, name, file, flags, out_flags);
    };
    let Some(store) = take(id) else {
        return ffi::SQLITE_CANTOPEN;
    };
    ptr::write(
        file.cast::<RamFile>(),
        RamFile {
            base: sqlite3_file { methods: &METHODS },
            store: Arc::into_raw(store),
        },
    );
    if !out_flags.is_null() {
        *out_flags = flags;
    }
    ffi::SQLITE_OK
}

unsafe fn store<'a>(file: *mut sqlite3_file) -> &'a Store {
    &*(*file.cast::<RamFile>()).store
}

unsafe extern "C" fn close(file: *mut sqlite3_file) -> c_int {
    let ram = file.cast::<RamFile>();
    drop(Arc::from_raw((*ram).store));
    (*ram).base.methods = ptr::null();
    ffi::SQLITE_OK
}

unsafe extern "C" fn read(
    file: *mut sqlite3_file,
    buffer: *mut c_void,
    amount: c_int,
    offset: i64,
) -> c_int {
    let buffer = std::slice::from_raw_parts_mut(buffer.cast::<u8>(), amount.max(0) as usize);
    if store(file).read(offset.max(0) as u64, buffer) {
        return ffi::SQLITE_OK;
    }
    ffi::SQLITE_IOERR_SHORT_READ
}

unsafe extern "C" fn write(
    file: *mut sqlite3_file,
    data: *const c_void,
    amount: c_int,
    offset: i64,
) -> c_int {
    let data = std::slice::from_raw_parts(data.cast::<u8>(), amount.max(0) as usize);
    if store(file).write(offset.max(0) as u64, data) {
        return ffi::SQLITE_OK;
    }
    ffi::SQLITE_IOERR_WRITE
}

unsafe extern "C" fn truncate(file: *mut sqlite3_file, size: i64) -> c_int {
    store(file).truncate(size.max(0) as u64);
    ffi::SQLITE_OK
}

unsafe extern "C" fn sync(_: *mut sqlite3_file, _: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn file_size(file: *mut sqlite3_file, size: *mut i64) -> c_int {
    *size = store(file).size() as i64;
    ffi::SQLITE_OK
}

unsafe extern "C" fn lock(_: *mut sqlite3_file, _: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn check_reserved_lock(_: *mut sqlite3_file, out: *mut c_int) -> c_int {
    *out = 0;
    ffi::SQLITE_OK
}

/// A commit's second phase seals everything it wrote into one log record.
unsafe extern "C" fn file_control(file: *mut sqlite3_file, op: c_int, _: *mut c_void) -> c_int {
    if op != ffi::SQLITE_FCNTL_COMMIT_PHASETWO {
        return ffi::SQLITE_NOTFOUND;
    }
    store(file).seal();
    ffi::SQLITE_OK
}

unsafe extern "C" fn sector_size(_: *mut sqlite3_file) -> c_int {
    SECTOR_SIZE
}

unsafe extern "C" fn device_characteristics(_: *mut sqlite3_file) -> c_int {
    ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
}
