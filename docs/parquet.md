# Parquet files

The Python wheels include Parquet support starting with 0.5.0. The Python extension enables the `parquet` Cargo feature by default. To build from source:

```bash
make develop                                  # FEATURES defaults to parquet
uv run maturin build --release
make develop FEATURES=                        # build without Parquet
```

To check whether a build has it: `select count(*) from pragma_module_list where name = 'parquet'`.

## Virtual table

```python
db = turbosqlite.connect("app.db")
db.execute("create virtual table temp.trips using parquet('data/trips.parquet')")
db.all("select vendor, count(*) from trips where fare > 50 group by vendor")
```

The table has one column per top-level column of the file. `rowid` is the row's position in the file, counting from 0. The table is read-only. To copy the rows into an ordinary table, run `insert into t select * from trips`.

Create the table in `temp`, as above. A table created in `main` is stored in the database file: a build without the feature then fails to open it with `no such module: parquet`. A relative path is resolved against the process's working directory each time the file is read.

A query reads only the columns it uses. It also skips row groups whose min/max statistics rule out every row, for `=`, `<`, `<=`, `>` and `>=` against integer, float, boolean and string columns. SQLite still checks every row that is returned, so a row group with missing statistics is simply read.

The file is opened again for each scan. If its columns have changed since the table was created, the scan fails and asks you to recreate the table. Each statement reads one file; there is no glob or directory support.

## Types

| Parquet / Arrow type | SQLite value | declared type |
|---|---|---|
| boolean, int8–int64, uint8–uint32 | integer (booleans as 0 and 1) | INTEGER |
| uint64 | integer, or real above 2^63 − 1 | INTEGER |
| float16, float32, float64 | real (NaN becomes NULL) | REAL |
| string, large string, string view | text | TEXT |
| binary, large binary, fixed-size binary | blob | BLOB |
| decimal | text, exact (`'123.45'`) | TEXT |
| date, time, timestamp, duration, interval | text (`'2024-01-01'`, `'2023-11-14T22:13:20Z'`) | TEXT |
| list, struct, map, union | JSON text (`'[1,null,3]'`) | TEXT |
| dictionary, run-end encoded | as their value type | |

Timestamps with a named time zone such as `America/New_York` are printed with their offset. SQLite's date functions accept these strings.

SQLite column names ignore case, so a file with both `A` and `a` cannot be opened as a table; use `parquet_scan()` for it.

## Functions

`parquet_schema(path)` lists the columns, the same ones the virtual table would declare:

```sql
select name, type, sqlite_type, nullable from parquet_schema('data/trips.parquet');
-- ('vendor', 'Utf8', 'TEXT', 1), ('fare', 'Float64', 'REAL', 1), ...
```

`parquet_scan(path)` returns one row per file row, with the row as a JSON object in `value`. It works on any file without a `CREATE` statement, at the cost of encoding every value as JSON:

```sql
select value ->> 'vendor', value ->> 'fare' from parquet_scan('data/trips.parquet') limit 5;
```

SQLite fixes a table-valued function's columns before it sees the argument, so a function cannot return a file's own columns. That is why the typed form is a virtual table.

All three modules are direct-only: using them inside a view or trigger fails with `unsafe use of virtual table`, so a database file's schema cannot read Parquet files behind the caller's back.

## asyncio

`connect_async` handles Parquet queries like any other statement. Opening the file and decoding the first batch of 2048 rows happen inside the first step, so the first run of a statement usually overruns the 50 µs inline budget. That statement then runs on the worker thread from then on. Cancellation is checked between rows, so a cancelled scan stops after at most one more batch is decoded.

## Compression and size

Snappy, zstd, LZ4 and gzip are supported; Brotli is not. The feature adds about 10 MB to the extension (2.2 MB to 12.1 MB stripped, macOS arm64) and 3.3 MB to the wheel.
