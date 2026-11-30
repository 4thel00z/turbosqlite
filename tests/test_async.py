import asyncio
import time
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio

import turbosqlite

SLOW = "with recursive n(i) as (select 1 union all select i + 1 from n where i < ?) select count(*) from n"


@pytest_asyncio.fixture
async def db(tmp_path: Path) -> AsyncIterator[turbosqlite.AsyncConnection]:
    connection = turbosqlite.connect_async(str(tmp_path / "app.db"))
    await connection.execute("create table t(id integer primary key, name text)")
    yield connection
    await connection.close()


async def test_reads_and_writes(db: turbosqlite.AsyncConnection) -> None:
    assert await db.run("insert into t(name) values (?)", ("ada",)) == 1
    assert await db.one("select id, name from t") == (1, "ada")
    assert await db.value("select name from t where id = ?", (1,)) == "ada"
    assert await db.all("select name from t") == [("ada",)]
    assert await db.one("select * from t where id = 9") is None


async def test_writes_stay_ordered_before_later_reads(db: turbosqlite.AsyncConnection) -> None:
    write = db.run("insert into t(name) values ('x')")
    read = db.value("select count(*) from t")
    assert await asyncio.gather(write, read) == [1, 1]


async def test_gather_many_reads(db: turbosqlite.AsyncConnection) -> None:
    await db.many("insert into t(id, name) values (?, ?)", [(i, str(i)) for i in range(100)])
    by_id = db.prepare("select name from t where id = ?")
    names = await asyncio.gather(*(by_id.value((i,)) for i in range(100)))
    assert names == [str(i) for i in range(100)]


async def test_slow_read_finishes_on_the_worker(db: turbosqlite.AsyncConnection) -> None:
    assert await db.value(SLOW, (200_000,)) == 200_000
    assert await db.value(SLOW, (10,)) == 10


async def test_cancel_stops_a_running_statement(db: turbosqlite.AsyncConnection) -> None:
    task = asyncio.ensure_future(db.value(SLOW, (10**10,)))
    await asyncio.sleep(0.05)
    start = time.perf_counter()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await db.value("select 1") == 1
    assert time.perf_counter() - start < 1.0


async def test_errors_arrive_on_the_future(db: turbosqlite.AsyncConnection) -> None:
    await db.run("insert into t(id) values (1)")
    with pytest.raises(turbosqlite.IntegrityError):
        await db.run("insert into t(id) values (1)")
    with pytest.raises(turbosqlite.SqliteError, match="syntax error"):
        await db.one("selec 1")
    with pytest.raises(ValueError, match="takes 1 parameters"):
        await db.run("insert into t(id) values (?)", (1, 2))
    with pytest.raises(ValueError, match="takes 1 parameters"):
        await db.one("select ?", (1, 2))


async def test_named_parameters_on_the_worker(db: turbosqlite.AsyncConnection) -> None:
    await db.run("insert into t(id, name) values (:id, :name)", {"id": 5, "name": "five"})
    assert await db.value("select name from t where id = :id", {"id": 5}) == "five"


async def test_types_round_trip_through_the_worker(db: turbosqlite.AsyncConnection) -> None:
    row = (1, 2.5, "ä", b"\x00", None)
    await db.execute("create table v(a, b, c, d, e)")
    await db.run("insert into v values (?, ?, ?, ?, ?)", row)
    assert await db.one("select * from v") == row
    await db.run("insert into v values (?, ?, ?, ?, ?)", (2, 0.5, "", bytearray(b"ab"), None))
    assert await db.all("select d from v order by a") == [(b"\x00",), (b"ab",)]


async def test_close_then_calls_fail(tmp_path: Path) -> None:
    async with turbosqlite.connect_async(str(tmp_path / "x.db")) as db:
        assert await db.value("select 2") == 2
    with pytest.raises(turbosqlite.SqliteError, match="closed"):
        await db.value("select 1")


async def test_inline_can_be_disabled(tmp_path: Path) -> None:
    db = turbosqlite.connect_async(str(tmp_path / "y.db"), inline=False)
    assert await db.value("select 3") == 3
    await db.close()
