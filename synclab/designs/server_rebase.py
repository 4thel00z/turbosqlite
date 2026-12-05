"""One server orders every transaction; clients run theirs locally first and replay the unconfirmed ones on top."""

from __future__ import annotations

import json
from collections.abc import Callable

from synclab.designs.lww_hlc import AP
from synclab.sim import MS, Bug, Design, Env, Reply, Txn, answer
from synclab.tables import create, dump, execute, once, packed, restored, unpacked

EXTRA = """
begin;
create table pending(seq integer primary key, txn text);
create table log(lsn integer primary key, client integer, seq integer, txn text);
create table seen(client integer primary key, seq integer);
create table me(client integer, lsn integer, seq integer);
create table acked(client integer primary key, id integer, results text);
commit;
"""


class Node:
    interval = 50 * MS
    batch = 200

    def __init__(self, env: Env) -> None:
        self.env = env
        self.db = env.db("state")
        if create(self.db):
            self.db.execute(EXTRA)
            self.db.run("insert into me values (?, 0, 0)", (env.rng.getrandbits(48),))
        self.client = self.db.value("select client from me")
        if env.id:
            env.timer(env.rng.randint(0, self.interval), self.tick)

    def tick(self) -> None:
        waiting = tuple(self.db.all("select seq, txn from pending order by seq limit ?", (self.batch,)))
        if waiting:
            self.env.send(0, ("upload", self.client, waiting))
        self.env.send(0, ("pull", self.db.value("select lsn from me")))
        self.env.timer(self.interval, self.tick)

    def order(self, client: int, seq: int, text: str) -> tuple | None:
        self.db.execute("begin")
        results = once(self.db, unpacked(text), self.env.bug == "no-dedupe")
        self.db.run("insert into log(client, seq, txn) values (?, ?, ?)", (client, seq, text))
        self.db.run("insert into seen values (?, ?) on conflict do update set seq = excluded.seq", (client, seq))
        self.db.execute("commit")
        return results

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        if txn.read_only and not self.env.id:
            reply(Reply(True, execute(self.db, txn.statements)))
            return
        seq = self.db.value("select seq from me") + 1
        text = packed(txn)
        if not self.env.id:
            self.db.run("update me set seq = ?", (seq,))
            reply(answer(self.order(self.client, seq, text)))
            return
        latest = self.db.one("select id, results from acked where client = ?", (txn.client,))
        if latest and latest[0] >= txn.id and not txn.read_only:
            reply(answer(restored(latest[1]) if latest[0] == txn.id else None))
            return
        self.db.execute("begin")
        for (waiting,) in self.db.all("select txn from pending order by seq"):
            once(self.db, unpacked(waiting))
        results = once(self.db, txn)
        self.db.execute("rollback")
        if results and not txn.read_only:
            self.db.execute("begin")
            self.db.run("insert into pending values (?, ?)", (seq, text))
            self.db.run("update me set seq = ?", (seq,))
            self.db.run(
                "insert into acked values (?, ?, ?) "
                "on conflict(client) do update set id = excluded.id, results = excluded.results",
                (txn.client, txn.id, json.dumps(results)),
            )
            self.db.execute("commit")
        reply(answer(results))

    def receive(self, sender: int, message: tuple) -> None:
        kind, *rest = message
        if kind == "upload":
            client, waiting = rest
            for seq, text in waiting:
                last = self.db.value("select seq from seen where client = ?", (client,)) or 0
                if self.env.bug != "no-dedupe" and seq != last + 1:
                    continue
                self.order(client, seq, text)
        if kind == "pull":
            found = self.db.all(
                "select lsn, client, seq, txn from log where lsn > ? order by lsn limit ?", (rest[0], self.batch)
            )
            if found:
                self.env.send(sender, ("log", tuple(found)))
        if kind == "log":
            self.db.execute("begin")
            for lsn, client, seq, text in rest[0]:
                if lsn != self.db.value("select lsn from me") + 1:
                    continue
                once(self.db, unpacked(text), self.env.bug == "no-dedupe")
                self.db.run("update me set lsn = ?", (lsn,))
                if client == self.client:
                    self.db.run("delete from pending where seq <= ?", (seq,))
            self.db.execute("commit")

    def snapshot(self) -> dict[str, list]:
        return dump(self.db)


DESIGN = Design(
    name="server-rebase",
    summary="one server orders all writes; clients commit locally and replay their queue on server state (PowerSync)",
    build=Node,
    claims={
        "set": AP | {"no-lost", "no-phantom", "bounded-loss"},
        "append": AP | {"no-lost", "no-dup", "no-garbage", "session-order"},
        "churn": AP | {"private-exact", "paired-exact", "valid"},
    },
    faults=frozenset({"partition", "crash", "clock", "network", "wipe", "pause"}),
    waive={
        "wipe": frozenset({"no-lost", "private-exact", "paired-exact"}),
        "partition": frozenset({"bounded-loss"}),
        "crash": frozenset({"bounded-loss"}),
        "network": frozenset({"bounded-loss"}),
        "pause": frozenset({"bounded-loss"}),
    },
    nodes=5,
    sticky=True,
    spared=frozenset({0}),
    loss_window=300 * MS,
    bugs={"no-dedupe": Bug("the server applies an upload again when it is resent", "append", "network", "no-dup")},
)
