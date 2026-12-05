"""One writer ships its WAL pages to object storage at an interval; replicas apply them and serve reads."""

from __future__ import annotations

from collections.abc import Callable

import turbosqlite

from synclab import wal
from synclab.designs.lww_hlc import AP
from synclab.sim import MS, SECOND, Bug, Design, Disk, Env, Found, Reply, Txn, answer
from synclab.tables import create, dump, execute, transact

LOSSY = frozenset({"no-lost", "private-exact", "paired-exact", "serializable"})


def key(index: int) -> str:
    return f"seg/{index:08d}"


class Node:
    ship = SECOND
    poll = 500 * MS

    def __init__(self, env: Env) -> None:
        self.env = env
        self.meta = env.db("meta")
        if not self.meta.value("select count(*) from sqlite_master"):
            self.meta.execute(
                "create table me(next integer, offset integer, writer integer, ready integer, torn integer)"
            )
            self.meta.run("insert into me values (0, ?, ?, 0, 0)", (wal.HEADER, env.rng.getrandbits(48)))
        self.next, self.offset, self.writer, ready = self.meta.one("select next, offset, writer, ready from me")
        self.path = env.path("state")
        self.db: Disk | None = None
        self.busy = False
        self.end = self.offset
        if ready:
            self.open()
        if not self.db:
            self.fetch()
        env.timer(env.rng.randint(0, self.poll), self.tick)

    def open(self) -> None:
        self.db = self.env.db("state", file=True)
        create(self.db)
        self.meta.run("update me set ready = 1")

    def receive(self, sender: int, message: tuple) -> None:
        return

    def tick(self) -> None:
        if self.db:
            self.send()
        if not self.db:
            self.fetch()
        self.env.timer(self.ship if self.db else self.poll, self.tick)

    def save(self) -> None:
        self.meta.run("update me set next = ?, offset = ?, torn = 0", (self.next, self.offset))

    def send(self) -> None:
        if self.busy:
            return
        commits, end = wal.read(self.path, self.offset)
        if not commits:
            return
        if self.env.bug == "torn" and len(commits[-1][1]) > 1:
            size, pages = commits[-1]
            commits = (*commits[:-1], (size, pages[: len(pages) // 2]))
        self.busy = True
        self.end = end
        self.env.store.put(key(self.next), (self.writer, end, commits), self.sent, absent=True)

    def sent(self, found: Found) -> None:
        self.busy = False
        if found.status == "timeout":
            return
        if found.status == "conflict" and found.value[0] != self.writer:
            raise RuntimeError(f"segment {self.next} belongs to another writer")
        self.offset = found.value[1] if found.status == "conflict" else self.end
        self.next += 1
        self.save()

    def fetch(self) -> None:
        if self.busy:
            return
        self.busy = True
        self.env.store.get(key(self.next), self.fetched)

    def fetched(self, found: Found) -> None:
        self.busy = False
        if found.status == "timeout":
            return
        if found.status == "missing":
            self.restored()
            return
        self.meta.run("update me set torn = 1")
        wal.apply(self.path, found.value[2], self.env.step)
        self.next += 1
        self.save()
        self.fetch()

    def restored(self) -> None:
        if self.env.id or self.db:
            return
        self.busy = True
        self.env.store.put(key(self.next), (self.writer, wal.HEADER, ()), self.taken, absent=True)

    def taken(self, found: Found) -> None:
        self.busy = False
        mine = found.status == "conflict" and found.value[0] == self.writer
        if found.status != "ok" and not mine:
            return
        self.next += 1
        self.offset = wal.HEADER
        self.save()
        self.open()

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        if self.db:
            reply(answer(transact(self.db, txn)))
            return
        empty = not self.path.exists() or not self.path.stat().st_size
        if not self.env.id or not txn.read_only or empty or self.meta.value("select torn from me"):
            reply(Reply(False, hint=0))
            return
        db = turbosqlite.connect(str(self.path))
        try:
            reply(Reply(True, execute(db, txn.statements)))
        finally:
            db.close()

    def snapshot(self) -> dict[str, list]:
        if self.db:
            return dump(self.db)
        db = turbosqlite.connect(str(self.path))
        try:
            return dump(db)
        finally:
            db.close()


DESIGN = Design(
    name="page-shipping",
    summary="one writer ships WAL pages to object storage every second; replicas restore from it (Litestream)",
    build=Node,
    claims={
        "set": AP | {"no-lost", "no-phantom", "bounded-loss"},
        "append": AP | {"no-lost", "no-dup", "no-garbage", "serializable", "session-order"},
        "churn": AP | {"private-exact", "paired-exact", "valid"},
    },
    faults=frozenset({"partition", "crash", "clock", "network", "wipe", "pause", "bucket"}),
    waive={
        "wipe": LOSSY,
        "partition": frozenset({"bounded-loss"}),
        "crash": frozenset({"bounded-loss"}),
        "network": frozenset({"bounded-loss"}),
        "pause": frozenset({"bounded-loss"}),
    },
    loss_window=1500 * MS,
    bugs={"torn": Bug("a segment may end in the middle of a transaction", "append", "calm", "converge")},
)
