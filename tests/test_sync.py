import threading
from collections.abc import Iterator
from pathlib import Path

import pytest

import asyncsqlite


@pytest.fixture
def db() -> Iterator[asyncsqlite.Connection]:
    connection = asyncsqlite.connect(":memory:")
    connection.execute("create table t(id integer primary key, name text, score real, data blob)")
    yield connection
    connection.close()


def test_round_trips_every_storage_class(db: asyncsqlite.Connection) -> None:
    db.run("insert into t values (?, ?, ?, ?)", (1, "ä名", 2.5, b"\x00\xff"))
    db.run("insert into t values (?, ?, ?, ?)", (2, None, None, None))
    assert db.all("select * from t order by id") == [
        (1, "ä名", 2.5, b"\x00\xff"),
        (2, None, None, None),
    ]


def test_binds_subclasses_and_buffers(db: asyncsqlite.Connection) -> None:
    db.run("insert into t values (?, ?, ?, ?)", (True, "x", 1, memoryview(b"abc")))
    db.run("insert into t values (?, ?, ?, ?)", (2, "y", 1.0, bytearray(b"de")))
    assert db.all("select id, score, data from t order by id") == [(1, 1.0, b"abc"), (2, 1.0, b"de")]


def test_empty_text_and_blob(db: asyncsqlite.Connection) -> None:
    db.run("insert into t values (1, '', 0, x'')")
    assert db.one("select name, data from t") == ("", b"")


def test_one_value_and_missing_rows(db: asyncsqlite.Connection) -> None:
    db.run("insert into t(id, name) values (7, 'seven')")
    assert db.one("select id, name from t where id = ?", (7,)) == (7, "seven")
    assert db.value("select name from t where id = ?", (7,)) == "seven"
    assert db.one("select id from t where id = ?", (8,)) is None
    assert db.value("select id from t where id = ?", (8,)) is None


def test_parameter_containers(db: asyncsqlite.Connection) -> None:
    db.run("insert into t(id, name) values (?, ?)", [1, "list"])
    db.run("insert into t(id, name) values (:id, :name)", {"id": 2, "name": "dict"})
    db.run("insert into t(id, name) values (?, ?)", range(3, 5))
    assert db.all("select id, name from t order by id") == [(1, "list"), (2, "dict"), (3, "4")]


def test_parameter_errors(db: asyncsqlite.Connection) -> None:
    with pytest.raises(ValueError, match="takes 1 parameters, 2 given"):
        db.one("select ?", (1, 2))
    with pytest.raises(ValueError, match="none given"):
        db.one("select ?")
    with pytest.raises(TypeError, match="not str or bytes"):
        db.one("select ?", "a")
    with pytest.raises(TypeError, match="unsupported type object"):
        db.one("select ?", (object(),))
    with pytest.raises(OverflowError):
        db.one("select ?", (1 << 70,))
    with pytest.raises(ValueError, match="missing parameter :b"):
        db.one("select :a, :b", {"a": 1})
    assert db.one("select ?", (3,)) == (3,)


def test_large_integers_survive(db: asyncsqlite.Connection) -> None:
    for number in ((1 << 63) - 1, -(1 << 63), 0, -1):
        assert db.value("select ?", (number,)) == number


def test_integrity_error_carries_code(db: asyncsqlite.Connection) -> None:
    db.run("insert into t(id) values (1)")
    with pytest.raises(asyncsqlite.IntegrityError) as caught:
        db.run("insert into t(id) values (1)")
    assert caught.value.code == 1555
    assert isinstance(caught.value, asyncsqlite.SqliteError)


def test_syntax_error(db: asyncsqlite.Connection) -> None:
    with pytest.raises(asyncsqlite.SqliteError, match="syntax error"):
        db.one("selec 1")


def test_prepare_rejects_scripts(db: asyncsqlite.Connection) -> None:
    with pytest.raises(asyncsqlite.SqliteError, match="one statement"):
        db.prepare("select 1; select 2")
    assert db.prepare("select 1;  ").one() == (1,)


def test_statement_metadata(db: asyncsqlite.Connection) -> None:
    select = db.prepare("select id, name as label from t")
    assert select.columns == ["id", "label"]
    assert select.readonly
    assert not db.prepare("delete from t").readonly


def test_many_and_changes(db: asyncsqlite.Connection) -> None:
    add = db.prepare("insert into t(id, name) values (?, ?)")
    assert add.many((i, str(i)) for i in range(100)) == 100
    assert db.run("update t set score = 1 where id < 10") == 10
    assert db.value("select count(*) from t") == 100
    assert db.last_rowid == 99


def test_transactions(db: asyncsqlite.Connection) -> None:
    db.execute("begin")
    assert db.in_transaction
    db.run("insert into t(id) values (1)")
    db.execute("rollback")
    assert not db.in_transaction
    assert db.value("select count(*) from t") == 0


def test_statement_cache_eviction(db: asyncsqlite.Connection) -> None:
    for index in range(600):
        assert db.value(f"select {index}") == index


def test_closed_connection(db: asyncsqlite.Connection) -> None:
    select = db.prepare("select 1")
    db.close()
    with pytest.raises(asyncsqlite.SqliteError, match="closed"):
        select.one()
    with pytest.raises(asyncsqlite.SqliteError, match="closed"):
        db.one("select 1")
    del select


def test_threads_share_a_connection(db: asyncsqlite.Connection) -> None:
    add = db.prepare("insert into t(name) values (?)")

    def work() -> None:
        for _ in range(2000):
            add.run(("x",))
            db.value("select count(*) from t")

    threads = [threading.Thread(target=work) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert db.value("select count(*) from t") == 8000


def test_file_defaults(tmp_path: Path) -> None:
    path = str(tmp_path / "app.db")
    with asyncsqlite.connect(path) as db:
        assert db.value("pragma journal_mode") == "wal"
        assert db.value("pragma locking_mode") == "exclusive"
        db.execute("create table t(x)")
        with pytest.raises(asyncsqlite.BusyError):
            asyncsqlite.connect(path, timeout=0.05).value("select count(*) from t")
    with asyncsqlite.connect(path, exclusive=False) as first:
        with asyncsqlite.connect(path, exclusive=False) as second:
            first.run("insert into t values (1)")
            assert second.value("select count(*) from t") == 1
