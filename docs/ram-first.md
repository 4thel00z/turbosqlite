# RAM-first mode

```python
async with turbosqlite.connect_async("app.db", ram=True) as db:
    await db.run("insert into users(name) values (?)", ("ada",))   # returns once in RAM
    await db.durable()                                              # returns once on disk
```

The database file is loaded into memory. A commit returns as soon as it is in RAM. A background thread appends the pages each commit wrote to `app.db-ramlog`, batching commits that arrive within 10 ms into one write and one sync. `durable()` waits until every commit made so far is on disk; calling it once after many commits makes them durable for the cost of a single sync. In asyncio, autocommit writes also run inline on the loop thread, because a commit no longer waits for the disk.

Opening the database replays the log. Closing it, or letting the log pass 64 MiB, writes the log back into `app.db`, which stays an ordinary SQLite database that any other tool can open.

<details>
<summary><strong>Recovery, and the limits of RAM-first mode</strong></summary>

How the log stays safe:

- Every record carries a CRC-32 and a sequence number. Replay stops at the first torn or out-of-order record and cuts the log back to the last valid one.
- The log header records the database file's length and a checksum of its first 100 bytes. If the file was changed by something else since the log was written, opening it fails instead of replaying the log over newer data.
- A checkpoint appends and syncs a marker before it writes the database file, so recovery can finish a checkpoint that was interrupted.
- An `flock` on the log keeps a second process from opening the same database in RAM-first mode.

Limits:

- The whole database lives in RAM. While it grows, the copy can briefly take twice its size.
- One process owns the database while it is open. The `exclusive` option has no effect.
- Commits not yet covered by `durable()` can be lost in a crash: up to 10 ms of them, plus the time a sync takes.
- Every commit logs whole 4 KiB pages, even for a one-row change.
- Nothing slows commits down when they outpace the disk.
- Recovery and checkpoints read the whole log into memory.

</details>

## Durability and closing

`durable()` uses `F_FULLFSYNC` on macOS, which flushes the drive's own cache, and `fdatasync` elsewhere. On a database that is not RAM-first it runs a WAL checkpoint synced the same way.

`close()` commits a transaction left open, then returns once every commit is on disk, as if `durable()` ran first. With `commit_on_close=False` it rolls that transaction back instead. If the commit fails, for example on a deferred foreign key, `close()` raises (`IntegrityError`), rolls back, and closes the connection anyway. The async close also waits for writes still queued on the worker.

`with connect(...) as db:` and `async with connect_async(...) as db:` close on exit. Leaving the block normally commits an open transaction according to `commit_on_close`; leaving it because of an exception always rolls it back, as `sqlite3`'s context manager does. A connection that is garbage collected without `close()` behaves like `close()`, but any error is lost.
