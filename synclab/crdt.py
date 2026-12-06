"""Per-column CRDT metadata for the user tables: change capture by triggers and two merge rules."""

from __future__ import annotations

import hashlib
from collections.abc import Callable

import turbosqlite

from synclab.sim import MS, Database, Env, Reply, Txn, answer
from synclab.tables import TABLES, create, dump, execute, once

Change = tuple[str, int, str, object, int, int, int]

META = """
create table crdt_clock(
    tbl text, pk integer, col text, ver integer, site integer, dbv integer, primary key(tbl, pk, col)
) without rowid;
create index crdt_dbv on crdt_clock(dbv);
create table crdt_state(site integer, dbv integer, stamp integer, applying integer);
create table crdt_peer(site integer primary key, dbv integer);
"""
UPSERT = "on conflict do update set ver = {ver}, site = excluded.site, dbv = excluded.dbv"
GUARD = "when (select applying from crdt_state) = 0"


def mark(table: str, key: str, column: str, version: str, condition: str = "true") -> str:
    bump = "excluded.ver" if version == "stamp" else "ver + 1"
    return (
        f"insert into crdt_clock select '{table}', {key}, '{column}', {version}, site, dbv from crdt_state "
        f"where {condition} {UPSERT.format(ver=bump)};"
    )


def lww_triggers(table: str, pk: str, columns: tuple[str, ...]) -> str:
    inserted = "".join(mark(table, f"new.{pk}", column, "stamp") for column in ("+", *columns))
    updated = "".join(
        mark(table, f"new.{pk}", column, "stamp", f"old.{column} is not new.{column}") for column in columns
    )
    return f"""
create trigger crdt_{table}_insert after insert on {table} {GUARD} begin {inserted} end;
create trigger crdt_{table}_update after update on {table} {GUARD} begin {updated} end;
create trigger crdt_{table}_delete after delete on {table} {GUARD} begin
    delete from crdt_clock where tbl = '{table}' and pk = old.{pk};
    {mark(table, f"old.{pk}", "-", "stamp")}
end;
"""


def causal_triggers(table: str, pk: str, columns: tuple[str, ...]) -> str:
    inserted = "".join(mark(table, f"new.{pk}", column, "1") for column in ("-", *columns))
    updated = "".join(mark(table, f"new.{pk}", column, "1", f"old.{column} is not new.{column}") for column in columns)
    return f"""
insert into crdt_clock select '{table}', {pk}, '-', 1, 0, 0 from {table};
create trigger crdt_{table}_insert after insert on {table} {GUARD} begin {inserted} end;
create trigger crdt_{table}_update after update on {table} {GUARD} begin {updated} end;
create trigger crdt_{table}_delete after delete on {table} {GUARD} begin
    delete from crdt_clock where tbl = '{table}' and pk = old.{pk} and col != '-';
    {mark(table, f"old.{pk}", "-", "2")}
end;
"""


def install(db: Database, flavor: str, site: int) -> None:
    triggers = lww_triggers if flavor == "lww" else causal_triggers
    body = "".join(triggers(table, pk, columns) for table, (pk, columns) in TABLES.items())
    db.execute(f"begin; {META} insert into crdt_state values ({site}, 0, 0, 0); {body} commit;")


def write(db: Database, txn: Txn, stamp: int) -> tuple | None:
    db.execute("begin")
    db.run("update crdt_state set dbv = dbv + 1, stamp = ?", (stamp,))
    try:
        results = once(db, txn)
    except turbosqlite.IntegrityError:
        db.execute("rollback")
        return None
    db.execute("commit")
    return results


def select(db: Database, condition: str, params: tuple) -> tuple[Change, ...]:
    found = db.all(
        "select c.tbl, c.pk, c.col, c.ver, c.site, coalesce(s.ver, 0) from crdt_clock c "
        "left join crdt_clock s on s.tbl = c.tbl and s.pk = c.pk and s.col = '-' "
        f"where {condition} order by c.dbv, c.tbl, c.pk, c.col",
        params,
    )
    return tuple(
        (table, pk, column, cell(db, table, pk, column), version, site, length)
        for table, pk, column, version, site, length in found
    )


def cell(db: Database, table: str, pk: int, column: str) -> object:
    if column in ("+", "-"):
        return None
    return db.value(f"select {column} from {table} where {TABLES[table][0]} = ?", (pk,))


def changes(db: Database, since: int, upto: int, skip: int = 0) -> tuple[Change, ...]:
    return select(db, "c.dbv > ? and c.dbv <= ? and c.site != ?", (since, upto, skip))


def bucketed(db: Database, buckets: int, wanted: tuple[int, ...]) -> tuple[Change, ...]:
    marks = ", ".join("?" for bucket in wanted)
    return select(db, f"c.dbv > 0 and c.pk % ? in ({marks})", (buckets, *wanted))


def version(db: Database) -> int:
    return db.value("select dbv from crdt_state")


def record(db: Database, change: Change, dbv: int) -> None:
    db.run(
        "insert into crdt_clock values (?, ?, ?, ?, ?, ?) "
        "on conflict do update set ver = excluded.ver, site = excluded.site, dbv = excluded.dbv",
        (*change[:3], *change[4:6], dbv),
    )


def clock(db: Database, table: str, pk: int, column: str) -> tuple[int, int]:
    return db.one("select ver, site from crdt_clock where tbl = ? and pk = ? and col = ?", (table, pk, column)) or (
        0,
        0,
    )


def merge_lww(db: Database, change: Change, dbv: int) -> bool:
    table, pk, column, value, version, site = change[:6]
    key = TABLES[table][0]
    stamp = (version, site)
    tombstone = clock(db, table, pk, "-")
    if stamp <= tombstone:
        return False
    if column != "-":
        if stamp <= clock(db, table, pk, column):
            return False
        db.run(f"insert or ignore into {table}({key}) values (?)", (pk,))
        if column != "+":
            db.run(f"update {table} set {column} = ? where {key} = ?", (value, pk))
        record(db, change, dbv)
        return True
    cells = db.all("select col, ver, site from crdt_clock where tbl = ? and pk = ? and col != '-'", (table, pk))
    dead = [cell for cell, cell_version, cell_site in cells if (cell_version, cell_site) <= stamp]
    for cell in dead:
        db.run("delete from crdt_clock where tbl = ? and pk = ? and col = ?", (table, pk, cell))
        if cell != "+":
            db.run(f"update {table} set {cell} = null where {key} = ?", (pk,))
    if len(dead) == len(cells):
        db.run(f"delete from {table} where {key} = ?", (pk,))
    record(db, change, dbv)
    return True


def merge_causal(db: Database, change: Change, dbv: int, tiebreak: bool = True) -> bool:
    table, pk, column, value, version, site, length = change
    key = TABLES[table][0]
    local = clock(db, table, pk, "-")[0]
    if length < local:
        return False
    moved = length > local
    if moved:
        db.run("delete from crdt_clock where tbl = ? and pk = ? and col != '-'", (table, pk))
        db.run(f"delete from {table} where {key} = ?", (pk,))
        if length % 2:
            db.run(f"insert into {table}({key}) values (?)", (pk,))
        record(db, (table, pk, "-", None, length, site, length), dbv)
    current = clock(db, table, pk, column)
    stale = (version, site) <= current if tiebreak else version <= current[0]
    if column == "-" or not length % 2 or stale:
        return moved
    db.run(f"update {table} set {column} = ? where {key} = ?", (value, pk))
    record(db, change, dbv)
    return True


def merge(db: Database, flavor: str, incoming: tuple[Change, ...], tiebreak: bool = True) -> int:
    db.execute("begin")
    db.run("update crdt_state set applying = 1")
    dbv = version(db) + 1
    changed = sum(
        merge_lww(db, change, dbv) if flavor == "lww" else merge_causal(db, change, dbv, tiebreak)
        for change in incoming
    )
    newest = max((change[4] for change in incoming), default=0)
    db.run("update crdt_state set applying = 0, dbv = dbv + ?, stamp = max(stamp, ?)", (1 if changed else 0, newest))
    db.execute("commit")
    return changed


def digest(db: Database, buckets: int) -> tuple[bytes, ...]:
    hashes = [hashlib.blake2b(digest_size=8) for bucket in range(buckets)]
    found = db.all("select tbl, pk, col, ver, site from crdt_clock where dbv > 0 order by tbl, pk, col")
    for table, pk, column, version, site in found:
        hashes[pk % buckets].update(f"{table}|{pk}|{column}|{version}|{0 if column == '-' else site};".encode())
    return tuple(found.digest() for found in hashes)


class Replica:
    flavor = "causal"
    interval = 150 * MS

    def __init__(self, env: Env) -> None:
        self.env = env
        self.db = env.db("state")
        if create(self.db):
            install(self.db, self.flavor, env.rng.getrandbits(48))
        self.site = self.db.value("select site from crdt_state")
        env.timer(env.rng.randint(0, self.interval), self.tick)

    def stamp(self) -> int:
        return self.db.value("select stamp from crdt_state") + 1

    def partners(self) -> list[int]:
        return [self.env.rng.choice(self.env.peers)]

    def tick(self) -> None:
        known = tuple(self.db.all("select site, dbv from crdt_peer"))
        for partner in self.partners():
            self.env.send(partner, ("pull", self.site, known))
        self.env.timer(self.interval, self.tick)

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        if txn.read_only:
            reply(Reply(True, execute(self.db, txn.statements)))
            return
        reply(answer(write(self.db, txn, self.stamp())))

    def receive(self, sender: int, message: tuple) -> None:
        kind, *rest = message
        if kind == "pull":
            site, known = rest
            upto = version(self.db)
            since = dict(known).get(self.site, 0)
            self.env.send(sender, ("changes", self.site, since, upto, changes(self.db, since, upto, site)))
        if kind == "changes":
            site, since, upto, incoming = rest
            have = self.db.value("select dbv from crdt_peer where site = ?", (site,)) or 0
            if since > have:
                return
            merge(self.db, self.flavor, incoming, self.env.bug != "no-tiebreak")
            self.db.run(
                "insert into crdt_peer values (?, ?) on conflict do update set dbv = max(dbv, excluded.dbv)",
                (site, upto),
            )

    def snapshot(self) -> dict[str, list]:
        return dump(self.db)
