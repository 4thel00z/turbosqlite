"""Commit latency and durability cost of RAM-first mode against SQLite settings
that give the same guarantee."""

import argparse
import asyncio
import os
import sqlite3
import tempfile
import time
from collections.abc import Awaitable, Callable
from pathlib import Path

import aiosqlite
import apsw

import asyncsqlite

INSERT = "insert into w(name, score) values (?, ?)"
POINT = "select id, name, score from w where id = ?"
SCHEMA = "create table w(id integer primary key, name text, score real)"
SEED = 10_000
NON_DURABLE = (
    "pragma locking_mode=exclusive",
    "pragma journal_mode=memory",
    "pragma synchronous=off",
    "pragma temp_store=memory",
)
DURABLE = (
    "pragma locking_mode=exclusive",
    "pragma journal_mode=wal",
    "pragma synchronous=full",
    "pragma fullfsync=1",
)


def calibration() -> float:
    start = time.perf_counter()
    sum(range(10**7))
    return time.perf_counter() - start


def best(bench: Callable[[int], None], count: int, reps: int) -> float:
    bench(max(1, count // 10))
    timings = []
    for _ in range(reps):
        start = time.perf_counter()
        bench(count)
        timings.append((time.perf_counter() - start) / count * 1e6)
    return min(timings)


async def best_async(bench: Callable[[int], Awaitable[None]], count: int, reps: int) -> float:
    await bench(max(1, count // 10))
    timings = []
    for _ in range(reps):
        start = time.perf_counter()
        await bench(count)
        timings.append((time.perf_counter() - start) / count * 1e6)
    return min(timings)


def sqlite3_db(path: Path, pragmas: tuple[str, ...]) -> sqlite3.Connection:
    db = sqlite3.connect(path, isolation_level=None)
    for pragma in pragmas:
        db.execute(pragma)
    db.execute(SCHEMA)
    db.executemany(INSERT, (("seed", 1.0) for _ in range(SEED)))
    return db


def apsw_db(path: Path) -> apsw.Connection:
    db = apsw.Connection(str(path))
    for pragma in NON_DURABLE:
        list(db.execute(pragma))
    db.execute(SCHEMA)
    db.executemany(INSERT, (("seed", 1.0) for _ in range(SEED)))
    return db


def ours_db(path: Path, ram: bool) -> asyncsqlite.Connection:
    db = asyncsqlite.connect(str(path), ram=ram)
    db.execute(SCHEMA)
    db.many(INSERT, [("seed", 1.0)] * SEED)
    return db


def sync_rows(root: Path, reps: int) -> None:
    print("\nsync, per autocommit insert and per point select, us")
    print(f"{'setup':<44}{'commit':>10}{'point':>10}")

    def report(name: str, commit: Callable[[int], None], point: Callable[[int], None]) -> None:
        print(f"{name:<44}{best(commit, 20_000, reps):>10.2f}{best(point, 100_000, reps):>10.3f}")

    db = sqlite3_db(root / "s3.db", NON_DURABLE)

    def sqlite3_commit(n: int) -> None:
        for _ in range(n):
            db.execute(INSERT, ("x", 1.0))

    def sqlite3_point(n: int) -> None:
        for i in range(n):
            db.execute(POINT, (i % SEED + 1,)).fetchone()

    report("sqlite3, memory journal, synchronous=off", sqlite3_commit, sqlite3_point)
    db.close()
    adb = apsw_db(root / "apsw.db")

    def apsw_commit(n: int) -> None:
        for _ in range(n):
            adb.execute(INSERT, ("x", 1.0))

    def apsw_point(n: int) -> None:
        for i in range(n):
            adb.execute(POINT, (i % SEED + 1,)).get

    report("apsw, memory journal, synchronous=off", apsw_commit, apsw_point)
    adb.close()
    for name, ram in (("asyncsqlite file (WAL, exclusive, normal)", False), ("asyncsqlite ram=True", True)):
        ours = ours_db(root / f"ours-{ram}.db", ram)
        insert = ours.prepare(INSERT)
        by_id = ours.prepare(POINT)

        def ours_commit(n: int) -> None:
            for _ in range(n):
                insert.run(("x", 1.0))

        def ours_point(n: int) -> None:
            for i in range(n):
                by_id.one((i % SEED + 1,))

        report(name, ours_commit, ours_point)
        ours.close()


def durable_rows(root: Path, reps: int) -> None:
    print("\ndurable on disk (F_FULLFSYNC on macOS), us per commit")
    print(f"{'setup':<52}{'us':>12}")
    db = sqlite3_db(root / "full.db", DURABLE)

    def full(n: int) -> None:
        for _ in range(n):
            db.execute(INSERT, ("x", 1.0))

    print(f"{'sqlite3, WAL, synchronous=full, fullfsync, each':<52}{best(full, 50, reps):>12.1f}")
    db.close()
    ours = ours_db(root / "ours-durable.db", True)
    insert = ours.prepare(INSERT)

    def each(n: int) -> None:
        for _ in range(n):
            insert.run(("x", 1.0))
            ours.durable()

    def batched(n: int) -> None:
        for _ in range(n):
            insert.run(("x", 1.0))
        ours.durable()

    print(f"{'asyncsqlite ram, durable() after each commit':<52}{best(each, 50, reps):>12.1f}")
    print(f"{'asyncsqlite ram, 10000 commits then one durable()':<52}{best(batched, 10_000, reps):>12.2f}")
    ours.close()


async def async_rows(root: Path, reps: int) -> None:
    print("\nasyncio, us per op")
    print(f"{'setup':<48}{'commit':>10}{'gather x1000':>14}{'point':>10}")
    sqlite3_db(root / "aio.db", ()).close()
    theirs = await aiosqlite.connect(root / "aio.db", isolation_level=None)
    for pragma in NON_DURABLE:
        await theirs.execute(pragma)

    async def commit(n: int) -> None:
        for _ in range(n):
            await theirs.execute(INSERT, ("x", 1.0))

    async def gathered(n: int) -> None:
        await asyncio.gather(*(theirs.execute(INSERT, ("x", 1.0)) for _ in range(n)))

    async def point(n: int) -> None:
        for i in range(n):
            async with theirs.execute(POINT, (i % SEED + 1,)) as cursor:
                await cursor.fetchone()

    cells = [await best_async(commit, 5_000, reps), await best_async(gathered, 1_000, reps), await best_async(point, 5_000, reps)]
    print(f"{'aiosqlite, memory journal, synchronous=off':<48}{cells[0]:>10.2f}{cells[1]:>14.2f}{cells[2]:>10.2f}")
    await theirs.close()
    for name, ram in (("asyncsqlite file (WAL, exclusive, normal)", False), ("asyncsqlite ram=True", True)):
        ours_db(root / f"aio-ours-{ram}.db", ram).close()
        ours = asyncsqlite.connect_async(str(root / f"aio-ours-{ram}.db"), ram=ram)
        insert = ours.prepare(INSERT)
        by_id = ours.prepare(POINT)

        async def commit(n: int) -> None:
            for _ in range(n):
                await insert.run(("x", 1.0))

        async def gathered(n: int) -> None:
            await asyncio.gather(*(insert.run(("x", 1.0)) for _ in range(n)))

        async def point(n: int) -> None:
            for i in range(n):
                await by_id.one((i % SEED + 1,))

        cells = [await best_async(commit, 20_000, reps), await best_async(gathered, 1_000, reps), await best_async(point, 20_000, reps)]
        print(f"{name:<48}{cells[0]:>10.2f}{cells[1]:>14.2f}{cells[2]:>10.2f}")
        await ours.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", default=os.path.expanduser("~"))
    parser.add_argument("--reps", type=int, default=5)
    args = parser.parse_args()
    print(f"load {os.getloadavg()[0]:.2f}  calibration {calibration():.3f} s")
    with tempfile.TemporaryDirectory(dir=args.dir) as scratch:
        root = Path(scratch)
        sync_rows(root, args.reps)
        durable_rows(root, args.reps)
        asyncio.run(async_rows(root, args.reps))
    print(f"\ncalibration after {calibration():.3f} s  load {os.getloadavg()[0]:.2f}")


if __name__ == "__main__":
    main()
