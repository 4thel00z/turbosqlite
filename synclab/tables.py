"""The user tables every design replicates, and helpers to run transactions on them."""

from __future__ import annotations

import json

from synclab.sim import Database, Statement, Txn

TABLES: dict[str, tuple[str, tuple[str, ...]]] = {
    "items": ("id", ("v",)),
    "lists": ("k", ("v",)),
    "docs": ("id", ("title", "body")),
}
PAIRED = range(1, 9)
SCHEMA = """
begin;
create table items(id integer primary key, v text);
create table lists(k integer primary key, v text);
create table docs(id integer primary key, title text, body text);
insert into docs(id) values (1), (2), (3), (4), (5), (6), (7), (8);
create table done(client integer primary key, id integer, results text);
commit;
"""


def create(db: Database) -> bool:
    if db.value("select count(*) from sqlite_master where name = 'items'"):
        return False
    db.execute(SCHEMA)
    return True


def execute(db: Database, statements: tuple[Statement, ...]) -> tuple:
    return tuple(
        tuple(db.all(sql, params)) if sql.startswith("select") else db.run(sql, params) for sql, params in statements
    )


def restored(text: str) -> tuple:
    return tuple(
        tuple(tuple(row) for row in result) if isinstance(result, list) else result for result in json.loads(text)
    )


def once(db: Database, txn: Txn, replay: bool = False) -> tuple | None:
    """Run a transaction inside the caller's open transaction, unless this client's request already ran.

    Returns the stored results for a repeat of the client's latest request, and None for an older one.
    """
    if txn.read_only or replay:
        return execute(db, txn.statements)
    latest = db.one("select id, results from done where client = ?", (txn.client,))
    if latest and latest[0] == txn.id:
        return restored(latest[1])
    if latest and latest[0] > txn.id:
        return None
    results = execute(db, txn.statements)
    db.run(
        "insert into done values (?, ?, ?) on conflict(client) do update set id = excluded.id, results = excluded.results",
        (txn.client, txn.id, json.dumps(results)),
    )
    return results


def transact(db: Database, txn: Txn, replay: bool = False) -> tuple | None:
    db.execute("begin")
    try:
        results = once(db, txn, replay)
    except Exception:
        db.execute("rollback")
        raise
    db.execute("commit")
    return results


def packed(txn: Txn) -> str:
    return json.dumps((txn.id, txn.client, txn.statements))


def unpacked(text: str) -> Txn:
    id, client, statements = json.loads(text)
    return Txn(id, tuple((sql, tuple(params)) for sql, params in statements), client)


def dump(db: Database) -> dict[str, list]:
    rows = {table: db.all(f"select * from {table} order by 1") for table in TABLES}
    return rows | {"integrity": db.all("pragma integrity_check")}
