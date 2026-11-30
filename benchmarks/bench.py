"""Per-operation latency of asyncsqlite against sqlite3 and apsw at matched settings."""

import argparse
import os
import sqlite3
import tempfile
import time
from collections.abc import Callable
from pathlib import Path

import apsw

import asyncsqlite

ROWS = 100_000
PRAGMAS = (
    "pragma locking_mode=exclusive",
    "pragma journal_mode=wal",
    "pragma synchronous=normal",
    "pragma temp_store=memory",
    f"pragma mmap_size={1 << 34}",
    "pragma cache_size=-262144",
)
POINT = "select id, name, score from t where id = ?"
SCAN = "select id, name, score from t limit 1000"
INSERT = "insert into w(id, name, score) values (?, ?, ?)"

Bench = Callable[[int], None]


def seed(path: Path) -> None:
    db = sqlite3.connect(path)
    db.execute("pragma journal_mode=wal")
    db.execute("create table t(id integer primary key, name text, score real)")
    db.execute("create table w(id integer primary key, name text, score real)")
    db.executemany(
        "insert into t values (?, ?, ?)",
        ((i, f"name-{i}", i * 0.5) for i in range(ROWS)),
    )
    db.commit()
    db.close()


def best(bench: Bench, count: int, reps: int) -> float:
    bench(max(1, count // 10))
    timings = []
    for _ in range(reps):
        start = time.perf_counter()
        bench(count)
        timings.append((time.perf_counter() - start) / count * 1e6)
    return min(timings)


def calibration() -> float:
    start = time.perf_counter()
    sum(range(10**7))
    return time.perf_counter() - start


def stdlib_benches(db: sqlite3.Connection) -> dict[str, Bench]:
    def point(n: int) -> None:
        for i in range(n):
            db.execute(POINT, (i % ROWS,)).fetchone()

    def scan(n: int) -> None:
        for _ in range(n):
            db.execute(SCAN).fetchall()

    def insert(n: int) -> None:
        db.execute("begin")
        db.executemany(INSERT, ((None, "x", 1.0) for _ in range(n)))
        db.execute("rollback")

    return {"point": point, "scan": scan, "insert": insert}


def apsw_benches(db: apsw.Connection) -> dict[str, Bench]:
    def point(n: int) -> None:
        for i in range(n):
            db.execute(POINT, (i % ROWS,)).fetchone()

    def scan(n: int) -> None:
        for _ in range(n):
            db.execute(SCAN).fetchall()

    def insert(n: int) -> None:
        db.execute("begin")
        db.executemany(INSERT, ((None, "x", 1.0) for _ in range(n)))
        db.execute("rollback")

    return {"point": point, "scan": scan, "insert": insert}


def ours_benches(db: asyncsqlite.Connection) -> dict[str, Bench]:
    by_id = db.prepare(POINT)
    first_rows = db.prepare(SCAN)
    add = db.prepare(INSERT)

    def point(n: int) -> None:
        for i in range(n):
            by_id.one((i % ROWS,))

    def scan(n: int) -> None:
        for _ in range(n):
            first_rows.all()

    def insert(n: int) -> None:
        db.execute("begin")
        add.many((None, "x", 1.0) for _ in range(n))
        db.execute("rollback")

    return {"point": point, "scan": scan, "insert": insert}


def ours_cached_benches(db: asyncsqlite.Connection) -> dict[str, Bench]:
    def point(n: int) -> None:
        for i in range(n):
            db.one(POINT, (i % ROWS,))

    def scan(n: int) -> None:
        for _ in range(n):
            db.all(SCAN)

    return {"point": point, "scan": scan}


def open_stdlib(path: Path, matched: bool) -> sqlite3.Connection:
    db = sqlite3.connect(path, isolation_level=None)
    if matched:
        for pragma in PRAGMAS:
            db.execute(pragma)
    return db


def open_apsw(path: Path) -> apsw.Connection:
    db = apsw.Connection(str(path))
    for pragma in PRAGMAS:
        db.execute(pragma)
    return db


def memory_copy_stdlib(path: Path) -> sqlite3.Connection:
    source = sqlite3.connect(path)
    db = sqlite3.connect(":memory:", isolation_level=None)
    source.backup(db)
    source.close()
    return db


def memory_copy_ours(path: Path) -> asyncsqlite.Connection:
    db = asyncsqlite.connect(":memory:")
    db.execute(f"attach database '{path}' as src")
    db.execute("create table t(id integer primary key, name text, score real)")
    db.execute("insert into t select * from src.t")
    db.execute("create table w(id integer primary key, name text, score real)")
    db.execute("detach database src")
    return db


def memory_copy_apsw(path: Path) -> apsw.Connection:
    db = apsw.Connection(":memory:")
    db.execute(f"attach database '{path}' as src")
    db.execute("create table t(id integer primary key, name text, score real)")
    db.execute("insert into t select * from src.t")
    db.execute("create table w(id integer primary key, name text, score real)")
    db.execute("detach database src")
    return db


def report(title: str, rows: dict[str, dict[str, Bench]], reps: int) -> None:
    sizes = {"point": 50_000, "scan": 300, "insert": 100_000}
    print(f"\n{title}")
    print(f"{'library':<28}{'point us':>12}{'scan 1000 us':>16}{'insert us/row':>16}")
    for name, benches in rows.items():
        cells = [
            f"{best(benches[op], sizes[op], reps):.3f}" if op in benches else "-"
            for op in ("point", "scan", "insert")
        ]
        print(f"{name:<28}{cells[0]:>12}{cells[1]:>16}{cells[2]:>16}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", default=os.path.expanduser("~"))
    parser.add_argument("--reps", type=int, default=7)
    args = parser.parse_args()
    print(f"load {os.getloadavg()[0]:.2f}  calibration {calibration():.3f} s")
    print(f"sqlite: ours {asyncsqlite.sqlite_version}, sqlite3 {sqlite3.sqlite_version}, apsw {apsw.sqlite_lib_version()}")
    with tempfile.TemporaryDirectory(dir=args.dir) as scratch:
        root = Path(scratch)
        for name in ("stock", "matched", "apsw", "ours", "ours-text"):
            seed(root / f"{name}.db")
        report(
            "file database, WAL",
            {
                "sqlite3 stock settings": stdlib_benches(open_stdlib(root / "stock.db", matched=False)),
                "sqlite3 matched": stdlib_benches(open_stdlib(root / "matched.db", matched=True)),
                "apsw matched": apsw_benches(open_apsw(root / "apsw.db")),
                "asyncsqlite prepared": ours_benches(asyncsqlite.connect(str(root / "ours.db"))),
                "asyncsqlite by sql text": ours_cached_benches(asyncsqlite.connect(str(root / "ours-text.db"))),
            },
            args.reps,
        )
        report(
            "in-memory database",
            {
                "sqlite3": stdlib_benches(memory_copy_stdlib(root / "stock.db")),
                "apsw": apsw_benches(memory_copy_apsw(root / "stock.db")),
                "asyncsqlite prepared": ours_benches(memory_copy_ours(root / "stock.db")),
            },
            args.reps,
        )
    print(f"\ncalibration after {calibration():.3f} s  load {os.getloadavg()[0]:.2f}")


if __name__ == "__main__":
    main()
