import gc
import sqlite3
from pathlib import Path

import pytest

import asyncsqlite


class Boom(Exception):
    pass


def main_file_rows(path: Path) -> list[tuple[int]]:
    db = sqlite3.connect(f"file:{path}?immutable=1", uri=True)
    try:
        return db.execute("select id from t order by id").fetchall()
    finally:
        db.close()


def log_of(path: Path) -> Path:
    return path.with_name(path.name + "-ramlog")


@pytest.mark.parametrize("ram", [False, True])
def test_with_block_leaves_commits_in_the_database_file(tmp_path: Path, ram: bool) -> None:
    path = tmp_path / "app.db"
    with asyncsqlite.connect(str(path), ram=ram) as db:
        db.execute("create table t(id integer primary key)")
        db.many("insert into t values (?)", [(i,) for i in range(100)])
    assert main_file_rows(path) == [(i,) for i in range(100)]
    assert not log_of(path).exists()


@pytest.mark.parametrize("ram", [False, True])
def test_with_block_closes_on_error(tmp_path: Path, ram: bool) -> None:
    path = tmp_path / "app.db"
    with pytest.raises(Boom):
        with asyncsqlite.connect(str(path), ram=ram) as db:
            db.execute("create table t(id integer primary key)")
            db.run("insert into t values (1)")
            raise Boom
    with pytest.raises(asyncsqlite.SqliteError, match="closed"):
        db.value("select 1")
    assert main_file_rows(path) == [(1,)]


def test_close_checkpoints_while_another_connection_is_open(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    other = sqlite3.connect(path)
    try:
        with asyncsqlite.connect(str(path), exclusive=False) as db:
            db.execute("create table t(id integer primary key)")
            db.run("insert into t values (1)")
            assert other.execute("select count(*) from t").fetchone() == (1,)
        assert main_file_rows(path) == [(1,)]
    finally:
        other.close()


def test_dropping_a_ram_connection_flushes_it(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    db = asyncsqlite.connect(str(path), ram=True)
    db.execute("create table t(id integer primary key)")
    db.run("insert into t values (1)")
    del db
    gc.collect()
    assert not log_of(path).exists()
    assert main_file_rows(path) == [(1,)]


@pytest.mark.parametrize("ram", [False, True])
async def test_async_with_block_leaves_commits_in_the_database_file(
    tmp_path: Path, ram: bool
) -> None:
    path = tmp_path / "app.db"
    async with asyncsqlite.connect_async(str(path), ram=ram) as db:
        await db.execute("create table t(id integer primary key)")
        insert = db.prepare("insert into t values (?)")
        for i in range(100):
            insert.run((i,))
    assert main_file_rows(path) == [(i,) for i in range(100)]
    assert not log_of(path).exists()


@pytest.mark.parametrize("ram", [False, True])
async def test_async_with_block_closes_on_error(tmp_path: Path, ram: bool) -> None:
    path = tmp_path / "app.db"
    with pytest.raises(Boom):
        async with asyncsqlite.connect_async(str(path), ram=ram) as db:
            await db.execute("create table t(id integer primary key)")
            await db.run("insert into t values (1)")
            raise Boom
    with pytest.raises(asyncsqlite.SqliteError, match="closed"):
        await db.value("select 1")
    assert main_file_rows(path) == [(1,)]


@pytest.mark.parametrize("ram", [False, True])
@pytest.mark.parametrize(("commit_on_close", "expected"), [(True, [(1,), (2,)]), (False, [(1,)])])
def test_close_ends_an_open_transaction(
    tmp_path: Path, ram: bool, commit_on_close: bool, expected: list[tuple[int]]
) -> None:
    path = tmp_path / "app.db"
    db = asyncsqlite.connect(str(path), ram=ram, commit_on_close=commit_on_close)
    db.execute("create table t(id integer primary key)")
    db.run("insert into t values (1)")
    db.execute("begin")
    db.run("insert into t values (2)")
    db.close()
    assert main_file_rows(path) == expected


@pytest.mark.parametrize("ram", [False, True])
def test_with_block_commits_an_open_transaction(tmp_path: Path, ram: bool) -> None:
    path = tmp_path / "app.db"
    with asyncsqlite.connect(str(path), ram=ram) as db:
        db.execute("create table t(id integer primary key)")
        db.execute("begin")
        db.run("insert into t values (1)")
    assert main_file_rows(path) == [(1,)]


@pytest.mark.parametrize("ram", [False, True])
def test_with_block_rolls_back_on_error(tmp_path: Path, ram: bool) -> None:
    path = tmp_path / "app.db"
    with pytest.raises(Boom):
        with asyncsqlite.connect(str(path), ram=ram) as db:
            db.execute("create table t(id integer primary key)")
            db.run("insert into t values (1)")
            db.execute("begin")
            db.run("insert into t values (2)")
            raise Boom
    assert main_file_rows(path) == [(1,)]


def test_failed_commit_on_close_raises_and_rolls_back(tmp_path: Path) -> None:
    path = tmp_path / "app.db"
    db = asyncsqlite.connect(str(path))
    db.execute(
        "pragma foreign_keys=on;"
        "create table parent(id integer primary key);"
        "create table child(id integer primary key, "
        "parent integer references parent(id) deferrable initially deferred);"
        "insert into child values (1, null)"
    )
    db.execute("begin")
    db.run("insert into child values (2, 99)")
    with pytest.raises(asyncsqlite.IntegrityError):
        db.close()
    with pytest.raises(asyncsqlite.SqliteError, match="closed"):
        db.value("select 1")
    check = sqlite3.connect(path)
    assert check.execute("select id from child").fetchall() == [(1,)]
    check.close()


@pytest.mark.parametrize("ram", [False, True])
@pytest.mark.parametrize(("commit_on_close", "expected"), [(True, [(1,), (2,)]), (False, [(1,)])])
async def test_async_close_ends_an_open_transaction(
    tmp_path: Path, ram: bool, commit_on_close: bool, expected: list[tuple[int]]
) -> None:
    path = tmp_path / "app.db"
    db = asyncsqlite.connect_async(str(path), ram=ram, commit_on_close=commit_on_close)
    await db.execute("create table t(id integer primary key)")
    await db.run("insert into t values (1)")
    await db.execute("begin")
    await db.run("insert into t values (2)")
    await db.close()
    assert main_file_rows(path) == expected


@pytest.mark.parametrize("ram", [False, True])
async def test_async_with_block_rolls_back_on_error(tmp_path: Path, ram: bool) -> None:
    path = tmp_path / "app.db"
    with pytest.raises(Boom):
        async with asyncsqlite.connect_async(str(path), ram=ram) as db:
            await db.execute("create table t(id integer primary key)")
            await db.run("insert into t values (1)")
            await db.execute("begin")
            await db.run("insert into t values (2)")
            raise Boom
    assert main_file_rows(path) == [(1,)]
