import asyncio
import os
import signal
import sqlite3
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

import asyncsqlite

BLOB = 1 << 20


def log_of(path: Path) -> Path:
    return path.with_name(path.name + "-ramlog")


def rows(path: Path) -> list[tuple[int, str]]:
    db = sqlite3.connect(path)
    try:
        assert db.execute("pragma integrity_check").fetchone() == ("ok",)
        return db.execute("select id, name from t order by id").fetchall()
    finally:
        db.close()


def crash_after(path: Path, script: str) -> None:
    body = textwrap.dedent(script)
    code = f"import os, asyncsqlite\ndb = asyncsqlite.connect({str(path)!r}, ram=True)\n{body}\nos._exit(0)\n"
    subprocess.run([sys.executable, "-c", code], check=True)


def test_close_leaves_an_ordinary_database(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    with asyncsqlite.connect(str(path), ram=True) as db:
        db.execute("create table t(id integer primary key, name text)")
        db.many("insert into t values (?, ?)", [(i, f"n{i}") for i in range(500)])
        assert log_of(path).exists()
        db.durable()
    assert not log_of(path).exists()
    assert len(rows(path)) == 500
    with asyncsqlite.connect(str(path), ram=True) as again:
        assert again.value("select count(*) from t") == 500


def test_rollback_leaves_nothing_behind(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    with asyncsqlite.connect(str(path), ram=True) as db:
        db.execute("create table t(id integer primary key, name text)")
        db.execute("begin")
        db.run("insert into t values (1, 'gone')")
        db.execute(
            "with recursive n(i) as (select 10 union all select i + 1 from n where i < 20000) "
            "insert into t select i, hex(randomblob(500)) from n"
        )
        db.execute("rollback")
        db.run("insert into t values (2, 'kept')")
        assert db.all("select id from t") == [(2,)]
    assert rows(path) == [(2, "kept")]


def test_one_owner_per_file(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    with asyncsqlite.connect(str(path), ram=True):
        with pytest.raises(asyncsqlite.BusyError, match="RAM mode"):
            asyncsqlite.connect(str(path), ram=True)


def test_durable_commits_survive_a_crash(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    crash_after(
        path,
        """
        db.execute("create table t(id integer primary key, name text)")
        for i in range(200):
            db.run("insert into t values (?, ?)", (i, f"n{i}"))
        db.durable()
        for i in range(200, 300):
            db.run("insert into t values (?, ?)", (i, f"n{i}"))
        """,
    )
    assert log_of(path).stat().st_size > 0
    with asyncsqlite.connect(str(path), ram=True) as db:
        count = db.value("select count(*) from t")
        assert 200 <= count <= 300
        assert db.all("select id from t order by id") == [(i,) for i in range(count)]
        assert db.value("pragma integrity_check") == "ok"


def test_torn_log_tail_is_ignored(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    crash_after(
        path,
        """
        db.execute("create table t(id integer primary key, name text)")
        db.run("insert into t values (1, 'a')")
        db.durable()
        """,
    )
    with log_of(path).open("ab") as log:
        log.write(b"ASRL" + b"\x07" * 37)
    with asyncsqlite.connect(str(path), ram=True) as db:
        assert db.all("select id, name from t") == [(1, "a")]
        db.run("insert into t values (2, 'b')")
    assert rows(path) == [(1, "a"), (2, "b")]


def test_leftover_wal_is_folded_in(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    code = textwrap.dedent(
        f"""
        import os, sqlite3
        db = sqlite3.connect({str(path)!r}, isolation_level=None)
        db.execute("pragma journal_mode=wal")
        db.execute("pragma wal_autocheckpoint=0")
        db.execute("create table t(id integer primary key, name text)")
        db.execute("insert into t values (1, 'from wal')")
        os._exit(0)
        """
    )
    subprocess.run([sys.executable, "-c", code], check=True)
    assert Path(str(path) + "-wal").stat().st_size > 0
    with asyncsqlite.connect(str(path), ram=True) as db:
        assert db.all("select id, name from t") == [(1, "from wal")]
        db.run("insert into t values (2, 'ram')")
    assert rows(path) == [(1, "from wal"), (2, "ram")]


def test_vacuum_shrinks_and_survives_reopen(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    with asyncsqlite.connect(str(path), ram=True) as db:
        db.execute("create table t(id integer primary key, name text)")
        db.many("insert into t values (?, ?)", [(i, "x" * 2000) for i in range(2000)])
        db.execute("create index t_name on t(name)")
        db.run("delete from t where id >= 10")
        db.execute("vacuum")
    assert len(rows(path)) == 10
    assert path.stat().st_size < 200_000


def test_log_is_checkpointed_past_its_limit(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    with asyncsqlite.connect(str(path), ram=True) as db:
        db.execute("create table t(id integer primary key, name text, payload blob)")
        for i in range(80):
            db.run("insert into t values (?, ?, ?)", (i, f"n{i}", bytes(BLOB)))
        db.durable()
        db.run("insert into t values (80, 'after', null)")
        db.durable()
        assert log_of(path).stat().st_size < 64 << 20
        assert path.stat().st_size > 32 << 20
        db.run("delete from t where id = 80")
        assert db.value("select count(*) from t") == 80
    assert len(rows(path)) == 80


def test_memory_path_ignores_ram() -> None:
    with asyncsqlite.connect(":memory:", ram=True) as db:
        assert db.value("select 1") == 1
        db.durable()


async def test_async_inline_writes_and_durable(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    db = asyncsqlite.connect_async(str(path), ram=True)
    await db.execute("create table t(id integer primary key, name text)")
    insert = db.prepare("insert into t values (?, ?)")
    await asyncio.gather(*(insert.run((i, f"n{i}")) for i in range(1000)))
    await db.durable()
    assert await db.value("select count(*) from t") == 1000
    queued = db.many("insert into t values (?, ?)", [(i, "late") for i in range(1000, 1100)])
    await db.durable()
    assert await queued == 100
    await db.close()
    assert len(rows(path)) == 1100


async def test_async_slow_inline_write_is_not_applied_twice(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    db = asyncsqlite.connect_async(str(path), ram=True)
    await db.execute("create table t(id integer primary key, name text)")
    slow = (
        "insert into t(name) select hex(randomblob(64)) from "
        "(with recursive n(i) as (select 1 union all select i + 1 from n where i < ?) select i from n)"
    )
    assert await db.run(slow, (200_000,)) == 200_000
    assert await db.value("select count(*) from t") == 200_000
    await db.execute("begin")
    assert await db.run(slow, (50_000,)) == 50_000
    await db.execute("rollback")
    assert await db.value("select count(*) from t") == 200_000
    await db.close()


@pytest.mark.parametrize("journal_mode", ["delete", "wal"])
def test_outside_write_blocks_replay(tmp_path: Path, journal_mode: str) -> None:
    path = tmp_path / "app.db"
    crash_after(
        path,
        """
        db.execute("create table t(id integer primary key, name text)")
        db.run("insert into t values (1, 'a')")
        db.durable()
        """,
    )
    outside = sqlite3.connect(path, isolation_level=None)
    outside.execute(f"pragma journal_mode={journal_mode}")
    outside.execute("create table t(id integer primary key, name text)")
    outside.execute("insert into t values (9, 'outside')")
    outside.close()
    with pytest.raises(asyncsqlite.SqliteError, match="changed outside RAM mode"):
        asyncsqlite.connect(str(path), ram=True)


def test_kill_during_log_writes_and_checkpoints(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    acks = tmp_path / "acks"
    code = textwrap.dedent(
        f"""
        import asyncsqlite
        db = asyncsqlite.connect({str(path)!r}, ram=True)
        db.execute("create table if not exists t(id integer primary key, name text, payload blob)")
        start = db.value("select coalesce(max(id), 0) from t") + 1
        with open({str(acks)!r}, "a") as acks:
            for i in range(start, start + 100_000):
                db.run("insert into t values (?, ?, randomblob(1 << 20))", (i, f"n{{i}}"))
                db.durable()
                acks.write(f"{{i}}\\n")
                acks.flush()
        """
    )
    acknowledged = 0
    for delay in (0.4, 0.9, 1.4, 2.1):
        child = subprocess.Popen([sys.executable, "-c", code])
        time.sleep(delay)
        child.send_signal(signal.SIGKILL)
        child.wait()
        ids = [int(line) for line in acks.read_text().split()]
        acknowledged = max([acknowledged, *ids])
        with asyncsqlite.connect(str(path), ram=True) as db:
            assert db.value("pragma integrity_check") == "ok"
            present = db.value("select coalesce(max(id), 0) from t")
            assert present >= acknowledged
            assert db.value("select count(*) from t") == present
            db.run("delete from t where id > ?", (acknowledged,))
    assert acknowledged > 64


async def test_async_durable_after_close_fails(tmp_path: Path) -> None:
    db = asyncsqlite.connect_async(str(tmp_path / "app.db"), ram=True)
    await db.close()
    with pytest.raises(asyncsqlite.SqliteError, match="closed"):
        await db.durable()
