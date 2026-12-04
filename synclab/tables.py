"""The user tables every design replicates, and helpers to run transactions on them."""

from __future__ import annotations

from synclab.sim import Database, Statement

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


def transact(db: Database, statements: tuple[Statement, ...]) -> tuple:
    db.execute("begin")
    try:
        results = execute(db, statements)
    except Exception:
        db.execute("rollback")
        raise
    db.execute("commit")
    return results


def dump(db: Database) -> dict[str, list]:
    rows = {table: db.all(f"select * from {table} order by 1") for table in TABLES}
    return rows | {"integrity": db.all("pragma integrity_check")}
