# Usage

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

Every query method takes the SQL and optional parameters, a sequence for `?` or a mapping for `:name`, and returns plain Python values:

| Method | Returns |
|---|---|
| `one(sql, params)` | the first row as a tuple, or `None` |
| `value(sql, params)` | the first column of the first row, or `None` |
| `all(sql, params)` | every row, as a list of tuples |
| `run(sql, params)` | the number of changed rows |
| `many(sql, rows)` | runs once per parameter set, returns the total changed rows |
| `execute(script)` | runs one or more statements without parameters |
| `prepare(sql)` | a `Statement` with the same methods, minus the SQL argument |
| `durable()` | waits until every commit so far is on disk |
| `close()` | commits an open transaction, then closes once every commit is on disk |

Methods that take SQL text reuse a cached prepared statement, so `db.one(sql, ...)` in a loop costs about the same as a `Statement`. Closing a connection also closes its statements: one used afterwards raises `SqliteError`. Connections also expose `last_rowid`, `total_changes` and `in_transaction`. Errors are `SqliteError` and its subclasses `IntegrityError`, `BusyError` and `InterruptedError`.

`connect(path, *, exclusive=True, timeout=5.0, ram=False, commit_on_close=True)` opens file databases in WAL mode with `synchronous=normal`, exclusive locking, a large page cache and memory-mapped reads. Pass `exclusive=False` to share the file with other processes; a locked database is retried for `timeout` seconds before `BusyError`.
