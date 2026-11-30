//! RAM-first databases. The whole database file lives in memory; each commit
//! copies the ranges it wrote into a record for a background writer, which
//! appends records to `<path>-ramlog` and syncs them in batches. On open the
//! database file is loaded and the log replayed; on close the log is folded
//! back into the database file, leaving an ordinary SQLite database.
//!
//! One process owns the database while it is open: an exclusive `flock` on
//! the log enforces that.

mod log;
mod record;
mod vfs;

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;

use parking_lot::Mutex;

pub use self::log::Waiter;
use self::log::{io_error, Files, Log};
use self::record::Identity;
use crate::{ffi, Database, Error, Result};

const LOG_SUFFIX: &str = "-ramlog";
const WAL_FORMAT: u8 = 2;
const FORMAT_OFFSET: usize = 18;

#[derive(Default)]
struct Image {
    bytes: Vec<u8>,
    dirty: HashMap<u64, usize>,
    logged_size: u64,
    seq: u64,
}

impl Image {
    fn apply(&mut self, offset: u64, data: &[u8]) -> bool {
        let Some(start) = usize::try_from(offset).ok() else {
            return false;
        };
        let Some(end) = start.checked_add(data.len()) else {
            return false;
        };
        if self.bytes.len() < end {
            self.bytes.resize(end, 0);
        }
        let Some(target) = self.bytes.get_mut(start..end) else {
            return false;
        };
        target.copy_from_slice(data);
        true
    }

    /// The record for everything written since the last one, or None when
    /// the commit changed nothing.
    fn seal(&mut self) -> Option<(u64, Vec<u8>)> {
        let size = self.bytes.len() as u64;
        if self.dirty.is_empty() && size == self.logged_size {
            return None;
        }
        let mut written = self.dirty.drain().collect::<Vec<_>>();
        written.sort_unstable();
        let ranges = written
            .into_iter()
            .filter_map(|(offset, length)| {
                let start = usize::try_from(offset).ok()?;
                let end = start.saturating_add(length).min(self.bytes.len());
                Some((offset, self.bytes.get(start..end)?))
            })
            .filter(|(_, bytes)| !bytes.is_empty())
            .collect::<Vec<_>>();
        self.seq += 1;
        self.logged_size = size;
        Some((self.seq, record::encode(self.seq, size, &ranges)))
    }
}

/// The in-memory database file and its page log.
pub struct Store {
    image: Mutex<Image>,
    log: Arc<Log>,
    writer: Mutex<Option<JoinHandle<()>>>,
}

impl Store {
    /// The seq of the latest commit.
    pub fn sealed(&self) -> u64 {
        self.log.sealed()
    }

    /// Blocks until every commit up to `seq` is on disk.
    pub fn wait_durable(&self, seq: u64) -> Result<()> {
        self.log.wait(seq)
    }

    /// Calls `waiter` once every commit up to `seq` is on disk.
    pub fn when_durable(&self, seq: u64, waiter: Waiter) {
        self.log.notify(seq, waiter);
    }

    fn read(&self, offset: u64, buffer: &mut [u8]) -> bool {
        let image = self.image.lock();
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        let available = image.bytes.get(start..).unwrap_or_default();
        let copied = available.len().min(buffer.len());
        let (filled, rest) = buffer.split_at_mut(copied);
        filled.copy_from_slice(available.get(..copied).unwrap_or_default());
        rest.fill(0);
        copied == buffer.len()
    }

    fn write(&self, offset: u64, data: &[u8]) -> bool {
        let mut image = self.image.lock();
        if !image.apply(offset, data) {
            return false;
        }
        let length = image.dirty.entry(offset).or_insert(0);
        *length = (*length).max(data.len());
        true
    }

    fn truncate(&self, size: u64) {
        let size = usize::try_from(size).unwrap_or(usize::MAX);
        self.image.lock().bytes.resize(size, 0);
    }

    fn size(&self) -> u64 {
        self.image.lock().bytes.len() as u64
    }

    fn seal(&self) {
        let sealed = self.image.lock().seal();
        let Some((seq, record)) = sealed else {
            return;
        };
        self.log.push(seq, record);
    }

    fn load(path: &str) -> Result<Self> {
        let mut log_path = PathBuf::from(path).into_os_string();
        log_path.push(LOG_SUFFIX);
        let log_path = PathBuf::from(log_path);
        let context = |error: std::io::Error| io_error(path, &error);
        let mut log_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&log_path)
            .map_err(context)?;
        lock_exclusive(&log_file, path)?;
        let mut logged = Vec::new();
        log_file.read_to_end(&mut logged).map_err(context)?;
        let identity = Identity::decode(&logged);
        let body = logged
            .get(record::HEADER_LENGTH..)
            .filter(|_| identity.is_some())
            .unwrap_or_default();
        let decoded = record::decode_all(body);
        let records = decoded.records;
        if records.is_empty() {
            fold_sidecars(path)?;
        }
        let mut database = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(context)?;
        sync_directory(path).map_err(context)?;
        let mut image = Image::default();
        database.read_to_end(&mut image.bytes).map_err(context)?;
        let on_disk = Identity::of(image.bytes.len() as u64, &image.bytes);
        let changed = identity != Some(on_disk) && !decoded.checkpointing;
        if !records.is_empty() && (changed || has_sidecars(path)) {
            return Err(Error::new(
                ffi::SQLITE_CANTOPEN,
                format!(
                    "{path} changed outside RAM mode since its page log was written; \
                     refusing to replay {path}{LOG_SUFFIX}"
                ),
            ));
        }
        for record in &records {
            for (offset, data) in &record.ranges {
                image.apply(*offset, data);
            }
            let size = usize::try_from(record.size).unwrap_or(usize::MAX);
            image.bytes.resize(size, 0);
        }
        image.logged_size = image.bytes.len() as u64;
        image.seq = records.last().map_or(0, |record| record.seq);
        let mut files = Files {
            database,
            log: log_file,
            log_length: (record::HEADER_LENGTH + decoded.length) as u64,
            log_path,
        };
        if records.is_empty() {
            files.restart().map_err(context)?;
        } else {
            if !decoded.checkpointing {
                files.log.set_len(files.log_length).map_err(context)?;
            }
            files.checkpoint()?;
        }
        let log = Arc::new(Log::starting_at(image.seq));
        let writer_log = Arc::clone(&log);
        let writer = std::thread::Builder::new()
            .name("turbosqlite-log".into())
            .spawn(move || log::run(writer_log, files))
            .map_err(context)?;
        Ok(Self {
            image: Mutex::new(image),
            log,
            writer: Mutex::new(Some(writer)),
        })
    }
}

impl Store {
    /// Flushes and checkpoints the log, stops the writer, and reports the
    /// first write or sync failure it hit.
    pub fn close(&self) -> Result<()> {
        self.log.close();
        if let Some(writer) = self.writer.lock().take() {
            let _ = writer.join();
        }
        self.log.failure()
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// Makes newly created files in the database's directory survive a crash.
fn sync_directory(path: &str) -> std::io::Result<()> {
    let parent = Path::new(path)
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    File::open(parent)?.sync_all()
}

fn has_sidecars(path: &str) -> bool {
    ["-wal", "-journal"]
        .iter()
        .any(|suffix| non_empty(&sidecar(path, suffix)))
}

fn lock_exclusive(file: &File, path: &str) -> Result<()> {
    // SAFETY: the descriptor belongs to `file`, which outlives the call.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(());
    }
    Err(Error::new(
        ffi::SQLITE_BUSY,
        format!("{path} is already open in RAM mode"),
    ))
}

fn non_empty(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|meta| meta.len() > 0)
}

fn sidecar(path: &str, suffix: &str) -> PathBuf {
    let mut name = PathBuf::from(path).into_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

/// Folds a WAL or a hot rollback journal left by ordinary SQLite use into
/// the database file and switches it to rollback-journal format, so loading
/// the file alone yields the whole database.
fn fold_sidecars(path: &str) -> Result<()> {
    let mut header = [0u8; FORMAT_OFFSET + 1];
    let wal_format = File::open(path)
        .and_then(|mut file| file.read_exact(&mut header))
        .is_ok_and(|()| header[FORMAT_OFFSET] == WAL_FORMAT);
    if !wal_format && !has_sidecars(path) {
        return Ok(());
    }
    Database::open(path)?.exec("pragma journal_mode=delete")
}

/// Opens `path` as a RAM-first database: SQLite reads and writes the
/// in-memory image, and commits reach disk through the page log.
pub fn open(path: &str) -> Result<(Database, Arc<Store>)> {
    vfs::register()?;
    let store = Arc::new(Store::load(path)?);
    let id = vfs::stage(Arc::clone(&store));
    let opened = Database::open_in(&vfs::uri(path, id), Some(vfs::NAME));
    vfs::unstage(id);
    Ok((opened?, store))
}
