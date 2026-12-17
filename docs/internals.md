# How it works

- **SQLite compiled in** with `SQLITE_THREADSAFE=2` (no per-call mutexes; each connection is serialized by its owner), `DEFAULT_MEMSTATUS=0`, and deprecated and shared-cache code left out.
- **Rows built directly**: tuples, ints, floats, strings and bytes are created with CPython API calls straight from SQLite's column buffers. Text and blob parameters are bound without a copy.
- **Statement cache**: every connection keeps its prepared statements, so SQL text is parsed once.
- **Inline asyncio**: a progress handler enforces the 50 µs budget for statements on the loop thread and checks the cancellation flag for statements on the worker.
- **sqlite-vector compiled in** with `SQLITE_CORE` and registered as each connection opens. The AVX2 and AVX-512 kernels are compiled with their own instruction-set flags and picked at run time by CPU detection, as upstream does. turbosqlite's changes are listed at the top of `crates/turbosqlite-core/vector/sqlite-vector.c`; the settings table `_sqliteai_vector` is created on the first `vector_quantize()` instead of in every database opened.
- **Parquet** (the `parquet` Cargo feature): three virtual table modules written in Rust against the arrow-rs `parquet` crate, registered as each connection opens. Every callback runs inside `catch_unwind`, so a panic on a malformed file becomes an SQLite error.
- **RAM-first VFS**: a custom SQLite VFS keeps the main database file in memory and records each commit's dirty pages when SQLite signals the end of the commit (`SQLITE_FCNTL_COMMIT_PHASETWO`). Every other file goes to the default VFS.
