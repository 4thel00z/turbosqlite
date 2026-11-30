//! The background writer: appends sealed records to the page log with one
//! disk sync per batch, reports how far the log is on disk, and folds the
//! log back into the database file once it grows past a limit.

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use super::record::{self, Identity};
use crate::{ffi, Error, Result};

/// How long queued commits wait for company before the writer flushes them,
/// unless someone is waiting for durability.
const FLUSH_INTERVAL: Duration = Duration::from_millis(10);
/// Queued bytes that wake the writer early.
const QUEUE_LIMIT: usize = 16 << 20;
/// Log size that triggers a checkpoint into the database file.
const CHECKPOINT_BYTES: u64 = 64 << 20;

pub type Waiter = Box<dyn FnOnce(Result<()>) + Send>;

#[derive(Default)]
struct Queue {
    records: Vec<Vec<u8>>,
    bytes: usize,
    urgent: bool,
    closing: bool,
}

#[derive(Default)]
struct Progress {
    durable: u64,
    failure: Option<Error>,
    waiters: Vec<(u64, Waiter)>,
}

impl Progress {
    fn outcome(&self, seq: u64) -> Option<Result<()>> {
        if let Some(failure) = &self.failure {
            return Some(Err(failure.clone()));
        }
        (self.durable >= seq).then_some(Ok(()))
    }
}

#[derive(Default)]
pub struct Log {
    queue: Mutex<Queue>,
    wake: Condvar,
    progress: Mutex<Progress>,
    progressed: Condvar,
    sealed: AtomicU64,
}

impl Log {
    pub fn starting_at(seq: u64) -> Self {
        let log = Self::default();
        log.sealed.store(seq, Ordering::Release);
        log.progress.lock().durable = seq;
        log
    }

    pub fn sealed(&self) -> u64 {
        self.sealed.load(Ordering::Acquire)
    }

    /// Queues a record. Only the first record of a batch wakes the writer, so
    /// a commit normally costs no system call.
    pub fn push(&self, seq: u64, record: Vec<u8>) {
        let mut queue = self.queue.lock();
        let first = queue.records.is_empty();
        queue.bytes += record.len();
        queue.records.push(record);
        let full = queue.bytes >= QUEUE_LIMIT;
        self.sealed.store(seq, Ordering::Release);
        drop(queue);
        if first || full {
            self.wake.notify_one();
        }
    }

    fn hurry(&self) {
        self.queue.lock().urgent = true;
        self.wake.notify_one();
    }

    /// Blocks until every record up to `seq` is on disk.
    pub fn wait(&self, seq: u64) -> Result<()> {
        let mut progress = self.progress.lock();
        if let Some(outcome) = progress.outcome(seq) {
            return outcome;
        }
        self.hurry();
        loop {
            if let Some(outcome) = progress.outcome(seq) {
                return outcome;
            }
            self.progressed.wait(&mut progress);
        }
    }

    /// Calls `waiter` once every record up to `seq` is on disk, right away
    /// on this thread if it already is, else on the writer thread.
    pub fn notify(&self, seq: u64, waiter: Waiter) {
        let mut progress = self.progress.lock();
        if let Some(outcome) = progress.outcome(seq) {
            drop(progress);
            waiter(outcome);
            return;
        }
        progress.waiters.push((seq, waiter));
        drop(progress);
        self.hurry();
    }

    pub fn close(&self) {
        self.queue.lock().closing = true;
        self.wake.notify_one();
    }

    fn publish(&self, seq: u64, outcome: Result<()>) {
        let mut progress = self.progress.lock();
        match outcome {
            Ok(()) => progress.durable = progress.durable.max(seq),
            Err(error) => progress.failure = Some(error),
        }
        let (ready, waiting) = std::mem::take(&mut progress.waiters)
            .into_iter()
            .partition::<Vec<_>, _>(|(seq, _)| progress.outcome(*seq).is_some());
        progress.waiters = waiting;
        let outcomes = ready
            .into_iter()
            .map(|(seq, waiter)| (progress.outcome(seq).unwrap_or(Ok(())), waiter))
            .collect::<Vec<_>>();
        drop(progress);
        self.progressed.notify_all();
        for (outcome, waiter) in outcomes {
            waiter(outcome);
        }
    }

    fn failed(&self) -> bool {
        self.progress.lock().failure.is_some()
    }

    /// The first write or sync failure, if any.
    pub fn failure(&self) -> Result<()> {
        self.progress.lock().failure.clone().map_or(Ok(()), Err)
    }

    /// The next batch and its last seq, after letting it gather for up to
    /// [`FLUSH_INTERVAL`]; also whether the log is closing.
    fn next_batch(&self) -> (Vec<Vec<u8>>, u64, bool) {
        let mut queue = self.queue.lock();
        while queue.records.is_empty() && !queue.closing {
            self.wake.wait(&mut queue);
        }
        if !queue.urgent && !queue.closing && queue.bytes < QUEUE_LIMIT {
            self.wake.wait_for(&mut queue, FLUSH_INTERVAL);
        }
        queue.urgent = false;
        queue.bytes = 0;
        (
            std::mem::take(&mut queue.records),
            self.sealed(),
            queue.closing,
        )
    }
}

pub fn io_error(context: &str, error: &io::Error) -> Error {
    Error::new(ffi::SQLITE_IOERR, format!("{context}: {error}"))
}

/// Flushes `file` to stable storage: `F_FULLFSYNC` on macOS, where plain
/// fsync leaves data in the drive cache, `fdatasync` elsewhere.
pub fn sync(file: &File) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        // SAFETY: the descriptor belongs to `file`, which outlives the call.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) } == 0 {
            return Ok(());
        }
        file.sync_all()
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = file.as_raw_fd();
        file.sync_data()
    }
}

pub struct Files {
    pub database: File,
    pub log: File,
    pub log_length: u64,
    pub log_path: std::path::PathBuf,
}

impl Files {
    /// Appends the batch with one write and one sync.
    fn append(&mut self, batch: &mut [Vec<u8>]) -> Result<()> {
        for record in batch.iter_mut() {
            record::seal(record);
        }
        let joined = batch.concat();
        self.log
            .write_all_at(&joined, self.log_length)
            .map_err(|error| io_error("appending to the page log", &error))?;
        self.log_length += joined.len() as u64;
        sync(&self.log).map_err(|error| io_error("syncing the page log", &error))
    }

    /// Empties the log and writes a header naming the database file as it
    /// is on disk now.
    pub fn restart(&mut self) -> io::Result<()> {
        let length = self.database.metadata()?.len();
        let mut start = vec![0; record::DATABASE_HEADER.min(length as usize)];
        self.database.read_exact_at(&mut start, 0)?;
        let header = Identity::of(length, &start).encode();
        self.log.set_len(0)?;
        self.log.write_all_at(&header, 0)?;
        sync(&self.log)?;
        self.log_length = header.len() as u64;
        Ok(())
    }

    /// Marks the log, applies it to the database file, syncs that, then
    /// restarts the log.
    pub fn checkpoint(&mut self) -> Result<()> {
        let start = record::HEADER_LENGTH as u64;
        if self.log_length <= start {
            return Ok(());
        }
        let context = |error: io::Error| io_error("checkpointing the page log", &error);
        let length = usize::try_from(self.log_length - start)
            .map_err(|_| Error::new(ffi::SQLITE_IOERR, "page log too large to checkpoint"))?;
        let mut bytes = vec![0; length];
        self.log.read_exact_at(&mut bytes, start).map_err(context)?;
        let records = record::decode_all(&bytes).records;
        self.log
            .write_all_at(&record::checkpoint_marker(), self.log_length)
            .map_err(context)?;
        sync(&self.log).map_err(context)?;
        for record in &records {
            for (offset, data) in &record.ranges {
                self.database.write_all_at(data, *offset).map_err(context)?;
            }
        }
        if let Some(last) = records.last() {
            self.database.set_len(last.size).map_err(context)?;
        }
        sync(&self.database).map_err(context)?;
        self.restart().map_err(context)
    }
}

/// The writer thread's loop. On close it flushes what is left, checkpoints
/// and removes the emptied log.
pub fn run(log: Arc<Log>, mut files: Files) {
    loop {
        let (mut batch, last, closing) = log.next_batch();
        if !batch.is_empty() && !log.failed() {
            let outcome = files.append(&mut batch);
            log.publish(last, outcome);
        }
        if !log.failed() && (closing || files.log_length >= CHECKPOINT_BYTES) {
            if let Err(error) = files.checkpoint() {
                log.publish(0, Err(error));
            }
        }
        if !closing {
            continue;
        }
        if !log.failed() {
            let _ = std::fs::remove_file(&files.log_path);
        }
        return;
    }
}
