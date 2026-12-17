<p align="center">
  <img src="https://raw.githubusercontent.com/4thel00z/turbosqlite/main/assets/logo.svg" width="128" height="128" alt="turbosqlite logo">
</p>

<h1 align="center">turbosqlite</h1>

<p align="center">
  <strong>Fast SQLite for Python. A Rust core with SQLite compiled in, sync and asyncio APIs, and a RAM-first mode whose commits take under a microsecond.</strong>
</p>

<p align="center">
  <a href="https://github.com/4thel00z/turbosqlite/actions/workflows/ci.yml"><img src="https://github.com/4thel00z/turbosqlite/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://pypi.org/project/turbosqlite/"><img src="https://img.shields.io/pypi/v/turbosqlite" alt="PyPI"></a>
  <img src="https://img.shields.io/badge/python-3.12%2B-3776AB?logo=python&logoColor=white" alt="Python 3.12+">
  <img src="https://img.shields.io/badge/rust-2021-000000?logo=rust&logoColor=white" alt="Rust 2021">
  <img src="https://img.shields.io/badge/sqlite-3.53.1-003B57?logo=sqlite&logoColor=white" alt="SQLite 3.53.1">
  <img src="https://img.shields.io/badge/asyncio-native-teal" alt="asyncio native">
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg" alt="MIT OR Apache-2.0"></a>
</p>

<p align="center">
  <a href="#usage">Usage</a> ·
  <a href="#asyncio">asyncio</a> ·
  <a href="#ram-first-mode">RAM-first mode</a> ·
  <a href="#vector-search">Vector search</a> ·
  <a href="#sync-lab">Sync lab</a> ·
  <a href="#docs">Docs</a>
</p>

---

Python's SQLite bindings spend most of each call outside SQLite: building cursors, converting rows through generic paths, and, for asyncio, hopping to a thread and back for every statement. turbosqlite removes that overhead. SQLite 3.53.1 is compiled into the extension with tuned flags, rows are built directly through the CPython API, prepared statements are cached per connection, and the asyncio API runs cheap statements on the event loop thread instead of a worker.

<p align="center"><img src="https://raw.githubusercontent.com/4thel00z/turbosqlite/main/assets/zines/why-faster.svg" width="760" alt="Most of a sqlite3 call happens outside SQLite. Point read: sqlite3 1.98 µs, apsw 1.06 µs, turbosqlite 0.59 µs."></p>

## Install

```bash
pip install turbosqlite
```

Wheels cover CPython 3.12–3.14 on Linux (glibc and musl, x86_64 and aarch64) and macOS (arm64 and x86_64). Building from source: [docs/development.md](docs/development.md).

## Usage

```python
import turbosqlite

db = turbosqlite.connect("app.db")
db.one("select id, name from users where id = ?", (1,))   # (1, 'ada')
db.value("select count(*) from users")                    # 3
```

<details>
<summary><strong>Full example: create, insert, query</strong></summary>

```python
import turbosqlite

with turbosqlite.connect("app.db") as db:
    db.execute("create table if not exists users(id integer primary key, name text)")
    db.run("insert into users(name) values (?)", ("ada",))      # 1, the changed-row count
    db.many("insert into users(name) values (?)", [("grace",), ("linus",)])

    by_id = db.prepare("select id, name from users where id = ?")
    by_id.one((1,))        # (1, 'ada'), or None when there is no row
    by_id.value((1,))      # 1, the first column only
    db.all("select * from users where name like :p", {"p": "a%"})   # [(1, 'ada')]
```

</details>

Every method, `connect()` option and error type: [docs/usage.md](docs/usage.md).

## asyncio

<p align="center"><img src="https://raw.githubusercontent.com/4thel00z/turbosqlite/main/assets/zines/asyncio.svg" width="760" alt="aiosqlite hops to a thread and back for every statement, 83 µs per point read. turbosqlite runs a fast read on the loop thread, 0.94 µs. A statement over 50 µs moves to the worker thread."></p>

```python
async with turbosqlite.connect_async("app.db") as db:
    row = await db.one("select * from users where id = ?", (1,))
```

<details>
<summary><strong>Full example: 100 reads at once</strong></summary>

```python
import asyncio
import turbosqlite


async def main() -> None:
    async with turbosqlite.connect_async("app.db") as db:
        names = await asyncio.gather(
            *(db.value("select name from users where id = ?", (i,)) for i in range(100))
        )
        print(names[:3])   # ['ada', 'grace', 'linus']


asyncio.run(main())
```

</details>

The inline budget, worker ordering and cancellation: [docs/asyncio.md](docs/asyncio.md).

## RAM-first mode

<p align="center"><img src="https://raw.githubusercontent.com/4thel00z/turbosqlite/main/assets/zines/ram-first.svg" width="760" alt="With ram=True a commit returns once it is in RAM. A background thread writes commits that arrive within 10 ms with one sync. await durable() waits for the disk. 10,000 commits then one durable(): 2.06 µs per commit."></p>

```python
async with turbosqlite.connect_async("app.db", ram=True) as db:
    await db.run("insert into events(body) values (?)", ("hello",))   # in RAM
    await db.durable()                                                 # on disk
```

<details>
<summary><strong>Full example: 10,000 commits, one sync</strong></summary>

```python
import asyncio
import turbosqlite


async def main() -> None:
    async with turbosqlite.connect_async("events.db", ram=True) as db:
        await db.execute("create table if not exists events(id integer primary key, body text)")
        for i in range(10_000):
            await db.run("insert into events(body) values (?)", (f"event {i}",))
        await db.durable()   # all 10,000 commits are on disk now


asyncio.run(main())
```

</details>

<p align="center"><img src="https://raw.githubusercontent.com/4thel00z/turbosqlite/main/assets/zines/crash-recovery.svg" width="760" alt="Every log record has a CRC-32 and a sequence number. Replay stops at the first torn record and cuts the log there. Tested by killing the process during log writes and checkpoints."></p>

`close()` commits an open transaction and returns once every commit is on disk, in both modes. Recovery rules, limits and durability: [docs/ram-first.md](docs/ram-first.md).

## Vector search

[sqlite-vector](https://github.com/sqliteai/sqlite-vector) is compiled into every connection, with no extension to load.

<p align="center"><img src="https://raw.githubusercontent.com/4thel00z/turbosqlite/main/assets/zines/vector-search.svg" width="760" alt="Top 10 of 100,000 vectors of 384 float32: table scan 11.7 ms, vector_preload 1.43 ms, vector_quantize 0.40 ms (approximate)."></p>

```python
db.execute("select vector_preload('docs', 'embedding')")
db.all("select rowid, distance from vector_full_scan('docs', 'embedding', vector_as_f32(?), 10)", (query,))
```

<details>
<summary><strong>Full example: store, preload, search</strong></summary>

```python
import turbosqlite

db = turbosqlite.connect("docs.db")
db.execute("create table if not exists docs(id integer primary key, title text, embedding blob)")
db.many(
    "insert into docs(title, embedding) values (?, vector_as_f32(?))",
    [("cats", "[0.9, 0.1, 0.0]"), ("dogs", "[0.8, 0.3, 0.1]"), ("tax law", "[0.0, 0.1, 0.9]")],
)
db.execute("select vector_init('docs', 'embedding', 'type=FLOAT32,dimension=3,distance=COSINE')")
db.execute("select vector_preload('docs', 'embedding')")

nearest = db.prepare(
    "select docs.title, round(v.distance, 3) "
    "from vector_full_scan('docs', 'embedding', vector_as_f32(?), 2) as v "
    "join docs on docs.id = v.rowid"
)
nearest.all(("[1.0, 0.2, 0.0]",))   # [('cats', 0.004), ('dogs', 0.02)]
db.close()
```

</details>

Preloading, quantizing, `track=1`, threads and what each costs: [docs/vector-search.md](docs/vector-search.md).

## Sync lab

Syncing a database between machines is the next feature. Before any of it goes into the library, ten candidate designs were built as prototypes and run through a fault simulator, so the choice rests on what each design keeps when things break. Nothing in `synclab/` ships in the wheel.

<p align="center"><img src="https://raw.githubusercontent.com/4thel00z/turbosqlite/main/assets/zines/sync-lab.svg" width="760" alt="Ten sync designs run in one simulator. Clients write to nodes that keep real turbosqlite databases. A nemesis cuts the network, kills a node mid-write, freezes a node for seconds, jumps a clock 5 minutes, loses and repeats messages, wipes a disk, flips a byte in a log and makes the bucket lie. Checkers then ask whether every acknowledged write is still there, whether all nodes agree, and whether the transactions could have run one by one. Then the same designs run again as OS processes over TCP with kill -9 and SIGSTOP. 10 designs, 4,980 runs, 0 broken claims, 17 planted bugs caught."></p>

```bash
make synclab        # every design under every fault, 5 seeds per case
make synclab-bugs   # switch on each design's planted bug and name the check that catches it
make synclab-live   # the same designs as real processes: TCP, kill -9, SIGSTOP
```

<details>
<summary><strong>The ten designs, 20 seeds per case</strong></summary>

| design | how it replicates | answered ok | write p50 | write p99 |
|---|---|---:|---:|---:|
| `lww-hlc` | last writer wins per column, through one hub | 99.2 % | 0 ms | 0 ms |
| `causal-length` | a counter per row and a version per column, peer to peer | 99.2 % | 0 ms | 0 ms |
| `gossip` | the same merge rule, spread by broadcast and range hashes | 99.1 % | 0 ms | 0 ms |
| `server-rebase` | a server orders writes, clients replay their queue on top | 99.2 % | 0 ms | 0 ms |
| `page-shipping` | one writer ships WAL pages to object storage | 98.3 % | 0 ms | 57.9 ms |
| `fenced-writer` | page shipping with a lease, failover and snapshots | 96.2 % | 33.2 ms | 361.9 ms |
| `object-log` | statement batches ordered by put-if-absent log entries | 98.4 % | 138.3 ms | 1222.3 ms |
| `raft-statements` | Raft over SQL statements | 98.4 % | 3.0 ms | 132.1 ms |
| `raft-pages` | Raft over WAL pages | 98.3 % | 3.0 ms | 122.7 ms |
| `raft-repair` | Raft with checksums and repair from peers | 98.1 % | 3.0 ms | 124.7 ms |

Times are simulated. The first five acknowledge a write once it is committed locally, which is why their median is 0 ms; they give up something in return, such as one of two concurrent edits to the same value, or the last second of writes when a disk is lost. Each design is judged only on what it claims. Clients send a request again when no answer comes, so every design has to recognize a request it has already run.

</details>

<details>
<summary><strong>What the lab found in its own designs</strong></summary>

- A node that was frozen in the middle of taking over as writer woke up after its place in the log had been compacted away, wrote into the gap and acknowledged writes nobody else would ever see. The fix is a second check of the manifest after the fence segment.
- A hub that was frozen for a few seconds answered a pull from a replica's previous life. The replica had lost its disk in the meantime, applied the reply and skipped everything before it. Replies now say where they start.
- A design that reads "is there a next log entry?" from the bucket serves stale reads when the bucket answers from two seconds ago.

</details>

What every fault does, what each check means, how `fenced-writer` works and what is still not covered: [docs/synclab.md](docs/synclab.md).

## Benchmarks

µs per operation on a file database in WAL mode, same pragmas on both sides, Apple M3 Pro:

| library | point read | scan 1000 rows | insert, per row |
|---|---:|---:|---:|
| sqlite3 | 1.98 | 381.7 | 0.661 |
| apsw | 1.06 | 185.1 | 0.341 |
| **turbosqlite** | **0.59** | **84.8** | **0.163** |

The asyncio, commit and vector tables, and how to reproduce them: [docs/benchmarks.md](docs/benchmarks.md).

## Docs

| page | covers |
|---|---|
| [usage](docs/usage.md) | the method table, `connect()` options, errors, the statement cache |
| [asyncio](docs/asyncio.md) | the 50 µs inline budget, the worker thread, cancellation |
| [RAM-first mode](docs/ram-first.md) | the page log, recovery, limits, `durable()` and `close()` |
| [vector search](docs/vector-search.md) | `vector_preload`, `vector_quantize`, `track=1`, threads, FLOAT16 |
| [Parquet files](docs/parquet.md) | the `parquet` build feature, virtual tables, `parquet_schema`, `parquet_scan`, types |
| [benchmarks](docs/benchmarks.md) | every table, the setup, `make bench` |
| [how it works](docs/internals.md) | build flags, row conversion, the RAM-first VFS |
| [development](docs/development.md) | building from source, make targets, CI, releasing, the zines |
| [sync lab](docs/synclab.md) | ten prototype sync designs and the fault simulator that tests them |

## License

Licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option. The bundled sqlite-vector is Copyright SQLite Cloud, Inc. under [Apache-2.0](crates/turbosqlite-core/vector/LICENSE.md). The zine fonts are under the SIL Open Font License ([Patrick Hand](assets/zines/fonts/OFL-PatrickHand.txt), [Gochi Hand](assets/zines/fonts/OFL-GochiHand.txt)).
