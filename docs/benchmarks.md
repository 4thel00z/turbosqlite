# Benchmarks

Apple M3 Pro, macOS 27.2, CPython 3.12. Each number is the best of several runs, in µs per operation; lower is better. Every comparison uses the same pragmas on both sides unless a row says otherwise. Reproduce with `make bench`.

**Sync, file database in WAL mode** (`benchmarks/bench.py`)

| library | point read | scan 1000 rows | insert, per row |
|---|---:|---:|---:|
| sqlite3, stock settings | 4.19 | 390.1 | 0.646 |
| sqlite3, matched | 1.98 | 381.7 | 0.661 |
| apsw, matched | 1.06 | 185.1 | 0.341 |
| **turbosqlite** | **0.59** | **84.8** | **0.163** |

**asyncio, file database in WAL mode** (`benchmarks/bench_async.py`)

| library | point read | 1000 gathered reads, per read | scan 1000 rows | insert + commit |
|---|---:|---:|---:|---:|
| aiosqlite | 83.04 | 49.00 | 437.2 | 63.95 |
| **turbosqlite** | **0.94** | **1.21** | **117.3** | **27.99** |

**Commits** (`benchmarks/bench_ram.py`)

| setup | sync commit | asyncio commit |
|---|---:|---:|
| sqlite3, `synchronous=off`, journal in memory | 4.11 | |
| apsw, `synchronous=off`, journal in memory | 3.26 | |
| aiosqlite, `synchronous=off`, journal in memory | | 31.41 |
| **turbosqlite `ram=True`** | **0.92** | **1.27** |

**Commits on disk**, flushed with `F_FULLFSYNC`

| setup | µs per commit |
|---|---:|
| sqlite3, `synchronous=full`, each commit synced | 2168 |
| turbosqlite `ram=True`, `durable()` after each commit | 2807 |
| **turbosqlite `ram=True`, 10,000 commits then one `durable()`** | **2.06** |

A commit that must be on disk before the next one starts is bound by the drive's flush, and turbosqlite is no faster there. The gain comes from many commits sharing one sync.
