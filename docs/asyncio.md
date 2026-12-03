# asyncio

```python
async with turbosqlite.connect_async("app.db") as db:
    row = await db.one("select * from users where id = ?", (1,))
    rows = await asyncio.gather(*(db.one("select name from users where id = ?", (i,)) for i in range(100)))
```

`AsyncConnection` has the same methods as `Connection`; each returns an awaitable future.

- A read-only statement runs on the event loop thread when the connection is idle and finishes within 50 µs. A statement that exceeds the budget is stopped, moved to the worker, and stays there.
- Writes to a file database and slower statements run on the connection's own worker thread, in submission order.
- Finished results wake the loop through one pipe write per batch of completions, not one per future.
- Cancelling the awaiting task interrupts the running statement.

`connect_async(path, *, exclusive=True, timeout=5.0, inline=True, ram=False, commit_on_close=True)`; `inline=False` sends every statement to the worker.
