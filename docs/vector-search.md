# Vector search

Every connection has the functions of [sqlite-vector](https://github.com/sqliteai/sqlite-vector) 1.2.0 ([API](https://github.com/sqliteai/sqlite-vector/blob/main/API.md)); there is no extension to load. Vectors are BLOBs in an ordinary column.

```python
db = turbosqlite.connect("app.db")
db.execute("create table docs(id integer primary key, embedding blob)")
db.run("insert into docs(embedding) values (vector_as_f32(?))", ("[0.1, 0.2, 0.3]",))
db.execute("select vector_init('docs', 'embedding', 'type=FLOAT32,dimension=3,distance=COSINE')")

nearest = db.prepare("select rowid, distance from vector_full_scan('docs', 'embedding', ?, 10)")
nearest.all((query_blob,))
```

turbosqlite adds two functions:

- `vector_preload(table, column)` keeps a copy of the column in memory, in the column's own type, and `vector_full_scan` with a `k` argument reads it instead of the table. The connection records the rowid of every row its writes touch, and the first scan after a write re-reads only those rows: at 400k × 1024 FLOAT16, a scan after inserting a row takes 13–15 ms, against 170–230 ms when 0.2 rebuilt the whole copy. The first write after a preload or a rebuild also builds a rowid lookup table, which adds about 7 ms at 400k rows. The copy is rebuilt when writes touch more than an eighth of it, when another connection commits, after DROP, ALTER or VACUUM, and for WITHOUT ROWID tables. Inside an open transaction with uncommitted writes, scans read the table, so rows that are later rolled back never enter the copy. The copy uses as much RAM as the column.
- Recording writes uses SQLite's preupdate hook, which also sees rows that `INSERT OR REPLACE` deletes. `DELETE FROM t` without a WHERE clause normally truncates the table, which skips the hook. The bundled SQLite is patched to ask the extension first, so only tables with a preloaded copy are deleted row by row: 45 ms instead of 15 ms for 100k rows. Other tables keep truncation. Preloading or dropping a copy resets the connection's authorizer, so every statement is prepared again for the new set of copied tables.
- `vector_preload_cleanup(table, column)` drops it.
- `vector_quantize(table, column)` stores a quantized snapshot of the column, which `vector_quantize_preload()` loads into memory, and `vector_quantize_scan` searches it. The on-disk snapshot does not follow writes; the preloaded copy does. Before each scan it re-encodes the rows this connection wrote since the last scan, about 10 µs per row, and the rows other connections appended (rowids above the largest it holds). UINT8 and INT8 rows keep the copy's value range; a value more than 1/32 of the range outside it, more written rows than an eighth of the table, or a schema change rebuilds the copy from the table instead (about 190 ms at 60k × 768). Writes inside an open transaction are applied once it ends. Updates by other connections wait for the next `vector_quantize()` unless the column was quantized with `track=1`, and every change on a table without a rowid waits for it. Rows deleted since the snapshot, or whose vector was set to NULL, are skipped: the scan looks each candidate up in the table, fetching 2k + 16 candidates and scanning again with twice as many if too many are gone, so this covers deletes from any connection. A new row that takes the rowid of a deleted one is ranked by the deleted row's vector, unless the copy is preloaded and this connection wrote the row or the column is tracked. At 100k × 384 the lookups add no measurable time for k = 10 and about 0.1–0.2 ms for k = 100.
- `vector_quantize(table, column, 'track=1')` adds a table `vector0log_<table>_<column>` and three triggers that log the rowid of every insert, update and delete, and stores the log position of the snapshot; preloaded copies on any connection replay the entries they have not seen, including when they are first loaded. The log keeps the newest 131072 entries, and a copy that is further behind rebuilds. At 20k × 1536 float32 in WAL mode the log adds up to 8% to batched inserts, about 9% (2 µs per row) to updates and 6 µs to an autocommit insert. `vector_quantize_cleanup()` removes the table and the triggers.

Scans over preloaded data, from `vector_preload()` or `vector_quantize_preload()`, are split across threads once there is more than 1 MB of vectors. `TURBOSQLITE_VECTOR_THREADS` caps the thread count; the default is the number of cores, at most 16. A scan reads about 150 MB per query at 100k × 384 float32, so it is limited by memory bandwidth from about 4 threads on.

With `connect_async`, statements that call `vector_full_scan`, `vector_quantize*` or `vector_preload*` always run on the worker thread: these scans run as C loops that SQLite's progress handler cannot interrupt, so they would overrun the inline budget, and cancelling one takes effect only once its scan finishes.

100,000 vectors of 384 float32, top 10, ms per query (`benchmarks/bench_vector.py`; the `sqlite3` row loads the upstream extension built with its own Makefile):

| setup | table scan | preloaded scan | quantized scan, default settings |
|---|---:|---:|---:|
| sqlite3 3.47.1 + sqlite-vector | 21.7 | | 1.36 |
| turbosqlite, 1 thread | 11.6 | 2.54 | 1.36 |
| turbosqlite, 4 threads | 11.7 | 1.38 | 0.41 |
| **turbosqlite, default (12 threads on this machine)** | **11.7** | **1.43** | **0.40** |

A table scan is mostly SQLite stepping through rows and copying each 1.5 KB blob out of its page; the distance arithmetic is about 1.3 ms of it. The quantized scan is approximate, so its results can differ from the exact ones.

FLOAT16 columns are converted to float32 eight or sixteen values per instruction (F16C or AVX-512 on x86, FCVTL on AArch64) instead of one value at a time as upstream does, and summed in float32. Vectors containing a NaN or an infinity fall back to upstream's code, which defines their distances. At 10,000 × 1024 FLOAT16 with cosine distance, a preloaded scan takes 1.33 ms on 1 thread (upstream: 4.07 ms) and 0.30 ms with threads, against 0.34 ms for the same data as FLOAT32.
