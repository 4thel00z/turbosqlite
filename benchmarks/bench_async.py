"""Per-operation latency of asyncsqlite's asyncio API against aiosqlite."""

import argparse
import asyncio
import os
import sqlite3
import tempfile
import time
from collections.abc import Awaitable, Callable
from pathlib import Path

import aiosqlite

import asyncsqlite

ROWS = 100_000
POINT = "select id, name, score from t where id = ?"
SCAN = "select id, name, score from t limit 1000"
INSERT = "insert into w(name, score) values (?, ?)"
PRAGMAS = (
    "pragma locking_mode=exclusive",
    "pragma journal_mode=wal",
    "pragma synchronous=normal",
    "pragma temp_store=memory",
    f"pragma mmap_size={1 << 34}",
    "pragma cache_size=-262144",
)

Bench = Callable[[int], Awaitable[None]]


def seed(path: Path) -> None:
    db = sqlite3.connect(path)
    db.execute("pragma journal_mode=wal")
    db.execute("create table t(id integer primary key, name text, score real)")
    db.execute("create table w(id integer primary key, name text, score real)")
    db.executemany("insert into t values (?, ?, ?)", ((i, f"name-{i}", i * 0.5) for i in range(ROWS)))
    db.commit()
    db.close()


async def best(bench: Bench, count: int, reps: int) -> float:
    await bench(max(1, count // 10))
    timings = []
    for _ in range(reps):
        start = time.perf_counter()
        await bench(count)
        timings.append((time.perf_counter() - start) / count * 1e6)
    return min(timings)


def calibration() -> float:
    start = time.perf_counter()
    sum(range(10**7))
    return time.perf_counter() - start


def aiosqlite_benches(db: aiosqlite.Connection) -> dict[str, Bench]:
    async def point(n: int) -> None:
        for i in range(n):
            async with db.execute(POINT, (i % ROWS,)) as cursor:
                await cursor.fetchone()

    async def gathered(n: int) -> None:
        async def one(i: int) -> None:
            async with db.execute(POINT, (i % ROWS,)) as cursor:
                await cursor.fetchone()

        await asyncio.gather(*(one(i) for i in range(n)))

    async def scan(n: int) -> None:
        for _ in range(n):
            await db.execute_fetchall(SCAN)

    async def insert(n: int) -> None:
        for _ in range(n):
            await db.execute(INSERT, ("x", 1.0))
            await db.commit()

    return {"point": point, "gathered": gathered, "scan": scan, "insert": insert}


def ours_benches(db: asyncsqlite.AsyncConnection) -> dict[str, Bench]:
    by_id = db.prepare(POINT)

    async def point(n: int) -> None:
        for i in range(n):
            await by_id.one((i % ROWS,))

    async def gathered(n: int) -> None:
        await asyncio.gather(*(by_id.one((i % ROWS,)) for i in range(n)))

    async def scan(n: int) -> None:
        for _ in range(n):
            await db.all(SCAN)

    async def insert(n: int) -> None:
        for _ in range(n):
            await db.run(INSERT, ("x", 1.0))

    return {"point": point, "gathered": gathered, "scan": scan, "insert": insert}


async def report(title: str, rows: dict[str, dict[str, Bench]], reps: int) -> None:
    sizes = {"point": 20_000, "gathered": 1_000, "scan": 300, "insert": 5_000}
    print(f"\n{title}")
    print(f"{'library':<16}{'point us':>12}{'gather x1000 us/op':>22}{'scan 1000 us':>16}{'insert+commit us':>20}")
    for name, benches in rows.items():
        cells = [f"{await best(benches[op], sizes[op], reps):.2f}" for op in sizes]
        print(f"{name:<16}{cells[0]:>12}{cells[1]:>22}{cells[2]:>16}{cells[3]:>20}")


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", default=os.path.expanduser("~"))
    parser.add_argument("--reps", type=int, default=5)
    args = parser.parse_args()
    print(f"load {os.getloadavg()[0]:.2f}  calibration {calibration():.3f} s")
    with tempfile.TemporaryDirectory(dir=args.dir) as scratch:
        root = Path(scratch)
        seed(root / "aio.db")
        seed(root / "ours.db")
        theirs = await aiosqlite.connect(root / "aio.db")
        for pragma in PRAGMAS:
            await theirs.execute(pragma)
        ours = asyncsqlite.connect_async(str(root / "ours.db"))
        await report(
            "file database, WAL, matched pragmas",
            {"aiosqlite": aiosqlite_benches(theirs), "asyncsqlite": ours_benches(ours)},
            args.reps,
        )
        await theirs.close()
        await ours.close()
    print(f"\ncalibration after {calibration():.3f} s  load {os.getloadavg()[0]:.2f}")


if __name__ == "__main__":
    asyncio.run(main())
