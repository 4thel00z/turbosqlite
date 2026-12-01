//! Crash tests for RAM-first databases. A worker process commits a seeded
//! workload while the harness kills it, tears or pads the page log, and
//! checks each recovered database against a model of that workload. On a
//! LazyFS mount the harness also drops every unsynced write after each
//! worker exits, as a power loss would.

use std::env;
use std::error::Error;
use std::ffi::CStr;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::FileExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use turbosqlite_core::ram::Store;
use turbosqlite_core::{ffi, ram, Database};

type Outcome<T> = Result<T, Box<dyn Error>>;
type Rows = Vec<Vec<i64>>;

const KEYS: u64 = 8;
const BLOB_WINDOW: i64 = 24;
const BLOB_BYTES: i64 = 1 << 20;
const LOG_HEADER: u64 = 20;
const CHECKPOINT_BYTES: i64 = 64 << 20;
const DEFAULT_ROUNDS: u32 = 40;

const SCHEMA: &str = "
    begin;
    create table txns(t integer primary key);
    create table appends(id integer primary key, t integer not null, k integer not null);
    create table counters(k integer primary key, n integer not null);
    create table blobs(t integer primary key, data blob not null);
    insert into counters(k, n) values (0, 0), (1, 0), (2, 0), (3, 0), (4, 0), (5, 0), (6, 0), (7, 0);
    commit;
";

fn mix(value: u64) -> u64 {
    let x = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = mix(self.0);
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }

    fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Append,
    Blob,
    Conflict,
    Rollback,
}

struct Txn {
    id: i64,
    kind: Kind,
    keys: Vec<i64>,
    durable: bool,
}

impl Txn {
    fn new(seed: u64, id: i64) -> Self {
        let r = mix(seed ^ mix(id as u64));
        let kind = match r % 16 {
            0 => Kind::Conflict,
            1 => Kind::Rollback,
            2 | 3 => Kind::Blob,
            _ => Kind::Append,
        };
        let count = 2 + (r >> 8) % 3;
        let start = (r >> 16) % KEYS;
        let step = 2 * ((r >> 24) % (KEYS / 2)) + 1;
        let keys = (0..count)
            .map(|i| ((start + i * step) % KEYS) as i64)
            .collect();
        Self {
            id,
            kind,
            keys,
            durable: (r >> 32).is_multiple_of(32),
        }
    }

    fn commits(&self) -> bool {
        matches!(self.kind, Kind::Append | Kind::Blob)
    }

    fn sql(&self) -> String {
        let end = if self.kind == Kind::Rollback {
            "rollback"
        } else {
            "commit"
        };
        format!("begin; {} {end};", self.statements())
    }

    fn statements(&self) -> String {
        let t = self.id;
        let appends = self
            .keys
            .iter()
            .map(|k| {
                format!(
                    "insert into appends(t, k) values ({t}, {k}); \
                     update counters set n = n + 1 where k = {k};"
                )
            })
            .collect::<String>();
        match self.kind {
            Kind::Append | Kind::Rollback => format!("insert into txns values ({t}); {appends}"),
            Kind::Blob => format!(
                "insert into txns values ({t}); \
                 insert into blobs values ({t}, randomblob({BLOB_BYTES})); \
                 delete from blobs where t < {};",
                t - BLOB_WINDOW
            ),
            Kind::Conflict => {
                format!("{appends} insert into txns values ({t}); insert into txns values ({t});")
            }
        }
    }
}

#[derive(PartialEq, Eq)]
struct State {
    txns: Rows,
    appends: Rows,
    counters: Rows,
    blobs: Rows,
}

impl State {
    fn model(seed: u64, last: i64) -> Self {
        let committed = (1..=last)
            .map(|id| Txn::new(seed, id))
            .filter(Txn::commits)
            .collect::<Vec<_>>();
        let appends = committed
            .iter()
            .filter(|txn| txn.kind == Kind::Append)
            .flat_map(|txn| txn.keys.iter().map(|k| vec![txn.id, *k]))
            .collect::<Rows>();
        let counters = (0..KEYS as i64)
            .map(|k| vec![k, appends.iter().filter(|row| row[1] == k).count() as i64])
            .collect();
        let blob_ids = committed
            .iter()
            .filter(|txn| txn.kind == Kind::Blob)
            .map(|txn| txn.id)
            .collect::<Vec<_>>();
        let kept_from = blob_ids.last().map_or(0, |newest| newest - BLOB_WINDOW);
        Self {
            txns: committed.iter().map(|txn| vec![txn.id]).collect(),
            appends,
            counters,
            blobs: blob_ids
                .into_iter()
                .filter(|id| *id >= kept_from)
                .map(|id| vec![id, BLOB_BYTES])
                .collect(),
        }
    }

    fn read(db: &Database) -> Outcome<Self> {
        Ok(Self {
            txns: rows(db, "select t from txns order by t")?,
            appends: rows(db, "select t, k from appends order by id")?,
            counters: rows(db, "select k, n from counters order by k")?,
            blobs: rows(db, "select t, length(data) from blobs order by t")?,
        })
    }

    fn last(&self) -> i64 {
        self.txns
            .last()
            .and_then(|row| row.first())
            .copied()
            .unwrap_or(0)
    }

    fn matches(&self, observed: &Self) -> Outcome<()> {
        same("txns", &self.txns, &observed.txns)?;
        same("appends", &self.appends, &observed.appends)?;
        same("counters", &self.counters, &observed.counters)?;
        same("blobs", &self.blobs, &observed.blobs)
    }
}

fn same(table: &str, expected: &[Vec<i64>], observed: &[Vec<i64>]) -> Outcome<()> {
    if expected == observed {
        return Ok(());
    }
    let index = expected
        .iter()
        .zip(observed)
        .position(|(want, got)| want != got)
        .unwrap_or(expected.len().min(observed.len()));
    Err(format!(
        "{table}: expected {} rows, found {}; first difference at row {index}: \
         expected {:?}, found {:?}",
        expected.len(),
        observed.len(),
        expected.get(index),
        observed.get(index),
    )
    .into())
}

fn rows(db: &Database, sql: &str) -> Outcome<Rows> {
    let statement = db.prepare(sql)?;
    let raw = statement.raw();
    let mut found = Vec::new();
    let result = loop {
        // SAFETY: this thread owns the connection and the statement is live.
        let rc = unsafe { ffi::sqlite3_step(raw) };
        if rc == ffi::SQLITE_DONE {
            break Ok(found);
        }
        if rc != ffi::SQLITE_ROW {
            break Err(db.error(rc));
        }
        // SAFETY: the statement has a current row.
        let columns = unsafe { ffi::sqlite3_column_count(raw) };
        found.push(
            (0..columns)
                // SAFETY: index is below the column count of the current row.
                .map(|index| unsafe { ffi::sqlite3_column_int64(raw, index) })
                .collect(),
        );
    };
    // SAFETY: the statement is not used again.
    unsafe { statement.finalize() };
    Ok(result?)
}

fn text(db: &Database, sql: &str) -> Outcome<String> {
    let statement = db.prepare(sql)?;
    let raw = statement.raw();
    // SAFETY: this thread owns the connection and the statement is live.
    let rc = unsafe { ffi::sqlite3_step(raw) };
    let value = (rc == ffi::SQLITE_ROW)
        // SAFETY: the statement has a current row with at least one column.
        .then(|| unsafe { ffi::sqlite3_column_text(raw, 0) })
        .filter(|pointer| !pointer.is_null())
        // SAFETY: SQLite returns a NUL-terminated string valid until the next step.
        .map(|pointer| {
            unsafe { CStr::from_ptr(pointer.cast()) }
                .to_string_lossy()
                .into_owned()
        });
    // SAFETY: the statement is not used again.
    unsafe { statement.finalize() };
    value.ok_or_else(|| format!("{sql} returned no text").into())
}

/// Opens `path` in RAM mode with the pragmas turbosqlite applies to every
/// RAM-first connection: the rollback journal stays in memory.
fn open_ram(path: &str) -> turbosqlite_core::Result<(Database, Arc<Store>)> {
    let (db, store) = ram::open(path)?;
    db.exec(
        "pragma locking_mode=exclusive; pragma journal_mode=memory; pragma synchronous=off; pragma temp_store=memory;",
    )?;
    Ok((db, store))
}

fn last_txn(db: &Database) -> Outcome<i64> {
    let found = rows(db, "select coalesce(max(t), 0) from txns")?;
    Ok(found
        .first()
        .and_then(|row| row.first())
        .copied()
        .unwrap_or(0))
}

fn utf8(path: &Path) -> Outcome<&str> {
    path.to_str().ok_or_else(|| "path is not UTF-8".into())
}

fn record(history: &mut File, line: &str) -> Outcome<()> {
    Ok(history.write_all(format!("{line}\n").as_bytes())?)
}

/// Where a worker kills itself: inside an open transaction, right after
/// acknowledging a commit, or right after acknowledging a durable commit.
const KILL_POINTS: [&str; 3] = ["open", "ack", "durable"];

fn crash() -> Outcome<()> {
    // SAFETY: sends a signal to this process; no memory is involved.
    unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
    Err("the worker outlived its own SIGKILL".into())
}

#[test]
#[ignore = "started by the chaos test"]
fn worker() -> Outcome<()> {
    let Ok(path) = env::var("CHAOS_DB") else {
        return Ok(());
    };
    let seed = env::var("CHAOS_SEED")?.parse::<u64>()?;
    let limit = env::var("CHAOS_LIMIT")?.parse::<i64>()?;
    let point = env::var("CHAOS_KILL_POINT").unwrap_or_default();
    let kill_after = env::var("CHAOS_KILL_AFTER").map_or(Ok(i64::MAX), |after| after.parse())?;
    let mut history = OpenOptions::new()
        .create(true)
        .append(true)
        .open(env::var("CHAOS_HISTORY")?)?;
    let log = format!("{path}-ramlog");
    let (db, store) = open_ram(&path)?;
    let start = last_txn(&db)? + 1;
    for (count, id) in (start..start.saturating_add(limit)).enumerate() {
        let txn = Txn::new(seed, id);
        let due = count as i64 >= kill_after;
        if due && point == "open" && txn.commits() {
            db.exec(&format!("begin; {}", txn.statements()))?;
            return crash();
        }
        let applied = db.exec(&txn.sql());
        if !txn.commits() {
            if applied.is_ok() && txn.kind == Kind::Conflict {
                return Err(format!("transaction {id} committed past a constraint error").into());
            }
            if db.in_transaction() {
                db.exec("rollback")?;
            }
            record(&mut history, &format!("fail {id}"))?;
            continue;
        }
        applied?;
        record(&mut history, &format!("ok {id}"))?;
        if due && point == "ack" {
            return crash();
        }
        if !txn.durable {
            continue;
        }
        store.wait_durable(store.sealed())?;
        let synced = fs::metadata(&log)?.len();
        record(&mut history, &format!("durable {id} {synced}"))?;
        if due && point == "durable" {
            return crash();
        }
    }
    drop(db);
    store.close()?;
    record(&mut history, "closed")
}

#[derive(Default)]
struct History {
    last_seen: i64,
    last_ok: i64,
    durable: i64,
    synced: u64,
    closed: bool,
    blob_bytes: i64,
}

impl History {
    /// Reads the lines the worker finished writing, then empties the file.
    fn take(path: &Path, seed: u64) -> Outcome<Self> {
        let written = fs::read_to_string(path).unwrap_or_default();
        fs::write(path, "")?;
        let mut history = Self::default();
        for line in written
            .split_inclusive('\n')
            .filter(|line| line.ends_with('\n'))
        {
            let mut words = line.split_whitespace();
            let event = words.next().unwrap_or_default();
            if event == "closed" {
                history.closed = true;
                continue;
            }
            let Some(id) = words.next().and_then(|word| word.parse::<i64>().ok()) else {
                continue;
            };
            history.last_seen = history.last_seen.max(id);
            if event == "ok" {
                history.last_ok = id;
                history.blob_bytes += i64::from(Txn::new(seed, id).kind == Kind::Blob) * BLOB_BYTES;
            }
            if event == "durable" {
                history.durable = id;
                history.synced = words.next().and_then(|word| word.parse().ok()).unwrap_or(0);
            }
        }
        Ok(history)
    }
}

#[derive(Default)]
struct Totals {
    killed: u32,
    closed: u32,
    skipped: u32,
    torn: u32,
    durable_acks: i64,
    blob_bytes: i64,
}

/// The fault FIFOs of a LazyFS mount the database lives on.
struct LazyFs {
    faults: PathBuf,
    done: BufReader<File>,
}

impl LazyFs {
    /// Reads `CHAOS_LAZYFS_FIFO` and `CHAOS_LAZYFS_DONE`. LazyFS writes to
    /// the second FIFO once per cleared cache and needs a reader for as long
    /// as it runs, so the read end stays open for the whole run.
    fn from_env() -> Outcome<Option<Self>> {
        let Ok(faults) = env::var("CHAOS_LAZYFS_FIFO") else {
            return Ok(None);
        };
        let done = File::open(env::var("CHAOS_LAZYFS_DONE")?)?;
        Ok(Some(Self {
            faults: faults.into(),
            done: BufReader::new(done),
        }))
    }

    /// Drops every write that was not synced, and waits until LazyFS is done.
    fn clear(&mut self) -> Outcome<()> {
        OpenOptions::new()
            .write(true)
            .open(&self.faults)?
            .write_all(b"lazyfs::clear-cache\n")?;
        let mut line = String::new();
        self.done.read_line(&mut line)?;
        if line.trim() != "finished::clear-cache" {
            return Err(format!("LazyFS answered {line:?} to clear-cache").into());
        }
        Ok(())
    }
}

struct Run {
    seed: u64,
    rng: Rng,
    path: PathBuf,
    log: PathBuf,
    history: PathBuf,
    scratch: PathBuf,
    lazyfs: Option<LazyFs>,
    planned: bool,
    acked: i64,
    ceiling: i64,
    synced: u64,
    totals: Totals,
}

impl Run {
    /// The database goes under `CHAOS_DIR` (the target directory by
    /// default); the history and copies stay in the target directory, out of
    /// reach of LazyFS.
    fn new(seed: u64, planned: bool) -> Outcome<Self> {
        let name = format!("chaos-{seed}");
        let scratch = Path::new(env!("CARGO_TARGET_TMPDIR")).join(&name);
        let dir = env::var("CHAOS_DIR")
            .map_or_else(|_| scratch.join("db"), |base| Path::new(&base).join(&name));
        for fresh in [&scratch, &dir] {
            if fresh.exists() {
                fs::remove_dir_all(fresh)?;
            }
            fs::create_dir_all(fresh)?;
        }
        let path = dir.join("app.db");
        let (db, store) = open_ram(utf8(&path)?)?;
        db.exec(SCHEMA)?;
        drop(db);
        store.close()?;
        Ok(Self {
            seed,
            rng: Rng(seed),
            log: dir.join("app.db-ramlog"),
            history: scratch.join("history"),
            lazyfs: LazyFs::from_env()?,
            planned,
            path,
            scratch,
            acked: 0,
            ceiling: 0,
            synced: LOG_HEADER,
            totals: Totals::default(),
        })
    }

    fn round(&mut self, number: u32, previous_skipped: bool) -> Outcome<bool> {
        let limit = if self.rng.below(6) == 0 {
            self.rng.between(50, 300)
        } else {
            u64::MAX / 4
        };
        let planned = self.planned || (!previous_skipped && self.rng.below(3) == 0);
        let plan = planned.then(|| {
            let point = KILL_POINTS[self.rng.below(KILL_POINTS.len() as u64) as usize];
            (point, self.rng.between(1, 3000))
        });
        let delay = if plan.is_some() {
            120_000
        } else if previous_skipped || self.rng.below(5) == 0 {
            self.rng.between(5, 60)
        } else {
            self.rng.between(100, 1500)
        };
        let killed = self.work(limit, plan, Duration::from_millis(delay))?;
        if let Some(lazyfs) = &mut self.lazyfs {
            lazyfs.clear()?;
        }
        let history = History::take(&self.history, self.seed)?;
        self.totals.durable_acks += i64::from(history.durable > 0);
        self.totals.blob_bytes += history.blob_bytes;
        self.acked = self.acked.max(history.durable);
        if history.durable > 0 {
            self.synced = history.synced;
        }
        if history.closed {
            self.acked = self.acked.max(history.last_ok);
        }
        self.ceiling = self.ceiling.max(history.last_seen) + i64::from(killed);
        let ending = match (killed, plan) {
            (false, _) => "closed".to_string(),
            (true, Some((point, after))) => format!("killed itself at {point} after {after} txns"),
            (true, None) => format!("killed after {delay}ms"),
        };
        if killed && self.rng.below(5) == 0 {
            self.totals.skipped += 1;
            println!(
                "round {number}: {ending}, ok {} durable {}; recovery left to the next worker",
                history.last_ok, history.durable
            );
            return Ok(true);
        }
        self.keep_copies()?;
        let tear = if killed && self.rng.below(4) == 0 {
            self.tear()?
        } else {
            Tear::default()
        };
        let last = self.recover(tear.damaged)?;
        self.synced = LOG_HEADER;
        if last < self.acked || last > self.ceiling {
            return Err(format!(
                "round {number}: recovered through txn {last}, expected between {} and {}",
                self.acked, self.ceiling
            )
            .into());
        }
        if !killed && !history.closed {
            return Err(format!("round {number}: worker exited without closing").into());
        }
        self.ceiling = last;
        println!(
            "round {number}: {ending}, ok {} durable {}{}, recovered through txn {last}",
            history.last_ok, history.durable, tear.description
        );
        Ok(false)
    }

    /// Runs a worker until it closes, kills itself as `plan` says, or
    /// `delay` passes and it is killed. Returns whether it was killed.
    fn work(&mut self, limit: u64, plan: Option<(&str, u64)>, delay: Duration) -> Outcome<bool> {
        let mut command = Command::new(env::current_exe()?);
        if let Some((point, after)) = plan {
            command
                .env("CHAOS_KILL_POINT", point)
                .env("CHAOS_KILL_AFTER", after.to_string());
        }
        let mut child = command
            .args(["worker", "--exact", "--ignored", "--nocapture"])
            .env("CHAOS_DB", &self.path)
            .env("CHAOS_HISTORY", &self.history)
            .env("CHAOS_SEED", self.seed.to_string())
            .env("CHAOS_LIMIT", limit.to_string())
            .stdout(Stdio::null())
            .spawn()?;
        let deadline = Instant::now() + delay;
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            if Instant::now() >= deadline {
                child.kill()?;
                break child.wait()?;
            }
            thread::sleep(Duration::from_millis(2));
        };
        if status.signal() == Some(libc::SIGKILL) {
            self.totals.killed += 1;
            return Ok(true);
        }
        if !status.success() {
            return Err(format!("worker failed: {status}").into());
        }
        self.totals.closed += 1;
        Ok(false)
    }

    fn keep_copies(&self) -> Outcome<()> {
        fs::copy(&self.path, self.scratch.join("before.db"))?;
        let copy = self.scratch.join("before.db-ramlog");
        if self.log.exists() {
            fs::copy(&self.log, copy)?;
        } else if copy.exists() {
            fs::remove_file(copy)?;
        }
        Ok(())
    }

    fn restore_copies(&self) -> Outcome<()> {
        fs::copy(self.scratch.join("before.db"), &self.path)?;
        fs::copy(self.scratch.join("before.db-ramlog"), &self.log)?;
        Ok(())
    }

    /// Damages the page log the way a crash can: cuts it, overwrites a
    /// range with random bytes, or appends random bytes. Cuts and overwrites
    /// stay past the length the log had at the last durable ack, since a
    /// crash cannot take back bytes that were synced. On LazyFS the recorded
    /// length may include writes the cleared cache dropped, so only appends.
    fn tear(&mut self) -> Outcome<Tear> {
        let length = fs::metadata(&self.log).map_or(0, |meta| meta.len());
        if length <= LOG_HEADER {
            return Ok(Tear::default());
        }
        self.totals.torn += 1;
        let synced = if length >= self.synced {
            self.synced.max(LOG_HEADER)
        } else {
            LOG_HEADER
        };
        let choice = if length > synced && self.lazyfs.is_none() {
            self.rng.below(3)
        } else {
            2
        };
        if choice == 0 {
            let cut = self.rng.between(synced, length);
            OpenOptions::new()
                .write(true)
                .open(&self.log)?
                .set_len(cut)?;
            return Ok(Tear {
                description: format!(", log cut {length} -> {cut} bytes (synced {synced})"),
                damaged: true,
            });
        }
        let garbage = |rng: &mut Rng, most: u64| {
            (0..rng.between(1, most.min(4096) + 1))
                .map(|_| rng.next() as u8)
                .collect::<Vec<_>>()
        };
        if choice == 1 {
            let at = self.rng.between(synced, length);
            let bytes = garbage(&mut self.rng, length - at);
            OpenOptions::new()
                .write(true)
                .open(&self.log)?
                .write_all_at(&bytes, at)?;
            return Ok(Tear {
                description: format!(
                    ", {} log bytes overwritten at {at} of {length} (synced {synced})",
                    bytes.len()
                ),
                damaged: true,
            });
        }
        let bytes = garbage(&mut self.rng, 4096);
        OpenOptions::new()
            .append(true)
            .open(&self.log)?
            .write_all(&bytes)?;
        Ok(Tear {
            description: format!(", {} garbage bytes appended to the log", bytes.len()),
            damaged: false,
        })
    }

    /// Opens the database in RAM mode, checks it against the model, closes
    /// it, and checks the folded file again through a plain connection.
    /// Returns the id of the last transaction found. When `damaged`, a synced
    /// checkpoint marker may have been cut or overwritten; open then refuses,
    /// and the undamaged files are restored.
    fn recover(&self, damaged: bool) -> Outcome<i64> {
        let path = utf8(&self.path)?;
        let (db, store) = match open_ram(path) {
            Ok(opened) => opened,
            Err(error) if damaged && error.message.contains("changed outside RAM mode") => {
                println!("  the tear hit a checkpoint marker and open refused; restoring the log");
                self.restore_copies()?;
                open_ram(path)?
            }
            Err(error) => return Err(error.into()),
        };
        let checked = verify(&db, self.seed);
        drop(db);
        store.close()?;
        let last = checked?;
        let plain = Database::open(path)?;
        let again = verify(&plain, self.seed)?;
        if again != last {
            return Err(
                format!("closed file holds txns through {again}, RAM mode saw {last}").into(),
            );
        }
        Ok(last)
    }
}

#[derive(Default)]
struct Tear {
    description: String,
    damaged: bool,
}

fn verify(db: &Database, seed: u64) -> Outcome<i64> {
    let integrity = text(db, "pragma integrity_check")?;
    if integrity != "ok" {
        return Err(format!("integrity_check: {integrity}").into());
    }
    let observed = State::read(db)?;
    let last = observed.last();
    State::model(seed, last).matches(&observed)?;
    Ok(last)
}

fn clock_seed() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos() as u64)
}

impl Totals {
    fn covered(&self) -> bool {
        self.durable_acks > 0 && self.blob_bytes >= 3 * CHECKPOINT_BYTES
    }
}

/// Runs at least `rounds` rounds, and more, up to four times as many, until
/// the workload has reached durable acks and three checkpoints.
fn chaos_rounds(seed: u64, rounds: u32, planned: bool) -> Outcome<()> {
    let mut run = Run::new(seed, planned)?;
    let mut skipped = false;
    let mut number = 0;
    while number < rounds || (!run.totals.covered() && number < rounds.saturating_mul(4)) {
        number += 1;
        skipped = run.round(number, skipped)?;
    }
    if skipped {
        run.recover(false)?;
    }
    let totals = &run.totals;
    println!(
        "{number} rounds: {} killed, {} closed, {} recoveries left to a worker, {} torn logs; \
         {} rounds with durable acks, {} MiB of blobs committed",
        totals.killed,
        totals.closed,
        totals.skipped,
        totals.torn,
        totals.durable_acks,
        totals.blob_bytes >> 20,
    );
    if !totals.covered() {
        return Err(
            "the workload never reached durable acks or three checkpoints; raise CHAOS_ROUNDS"
                .into(),
        );
    }
    Ok(())
}

#[test]
#[ignore = "kills worker processes for about a minute; run with make chaos"]
fn chaos() -> Outcome<()> {
    let seed = env::var("CHAOS_SEED").map_or(Ok(clock_seed()), |seed| seed.parse())?;
    let rounds = env::var("CHAOS_ROUNDS").map_or(Ok(DEFAULT_ROUNDS), |rounds| rounds.parse())?;
    let planned = env::var("CHAOS_PLANNED").is_ok_and(|value| value == "1");
    let lazyfs = env::var("CHAOS_LAZYFS_FIFO").is_ok();
    println!(
        "chaos: CHAOS_SEED={seed} CHAOS_ROUNDS={rounds} CHAOS_PLANNED={} LazyFS {}",
        u8::from(planned),
        if lazyfs { "on" } else { "off" }
    );
    let result = chaos_rounds(seed, rounds, planned);
    if let Err(error) = &result {
        eprintln!(
            "chaos failed; rerun with CHAOS_SEED={seed}, plus CHAOS_PLANNED=1 if it was set: {error}"
        );
    }
    result
}
