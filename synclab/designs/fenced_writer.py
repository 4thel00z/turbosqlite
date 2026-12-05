"""Page shipping with failover: any node can take the writer lease, and put-if-absent segments keep one history."""

from __future__ import annotations

import shutil
from collections.abc import Callable

import turbosqlite

from synclab import wal
from synclab.designs.raft_statements import DESIGN as RAFT
from synclab.sim import MS, SECOND, Bug, Design, Disk, Env, Found, Reply, Txn
from synclab.tables import TABLES, create, dump, execute, transact

LEASE = 2 * SECOND
Waiting = tuple[Txn, Callable[[Reply], None]]


def key(index: int) -> str:
    return f"seg/{index:08d}"


def refuse(waiting: list[Waiting]) -> None:
    for entry in waiting:
        entry[1](Reply(False))


class Node:
    poll = 200 * MS
    width = 16

    def __init__(self, env: Env) -> None:
        self.env = env
        self.meta = env.db("meta")
        if not self.meta.value("select count(*) from sqlite_master"):
            self.meta.execute("create table me(next integer); insert into me values (0);")
        self.next = self.meta.value("select next from me")
        self.path = env.path("state")
        self.work = env.path("work")
        env.close("work")
        wal.remove(self.work)
        self.uid = env.rng.getrandbits(48)
        self.role = "follower"
        self.epoch = 0
        self.version = 0
        self.manifest: tuple[int, int, int] | None = None
        self.busy = False
        self.span = 1
        self.outstanding = 0
        self.window: dict[int, Found] = {}
        self.db: Disk | None = None
        self.queue: list[Waiting] = []
        self.flushing = False
        self.offset = wal.HEADER
        self.made = 0
        self.ticks = 0
        self.batch: tuple[list[Waiting], list[tuple], tuple[wal.Commit, ...], int] = ([], [], (), 0)
        env.timer(env.rng.randint(0, self.poll), self.tick)

    def receive(self, sender: int, message: tuple) -> None:
        return

    def tick(self) -> None:
        self.env.timer(self.poll, self.tick)
        self.ticks += 1
        if self.role == "writer":
            if not self.ticks % 3:
                self.renew()
            return
        if self.busy:
            return
        self.busy = True
        self.env.store.get("manifest", self.looked)

    def looked(self, found: Found) -> None:
        if found.status == "timeout":
            self.busy = False
            return
        self.manifest = found.value
        self.version = found.version
        self.catch(self.consider)

    def catch(self, then: Callable[[], None]) -> None:
        self.window = {}
        self.outstanding = self.span
        for index in range(self.next, self.next + self.span):
            self.env.store.get(key(index), lambda found, index=index: self.caught(index, found, then))

    def caught(self, index: int, found: Found, then: Callable[[], None]) -> None:
        self.window[index] = found
        self.outstanding -= 1
        if self.outstanding:
            return
        while self.next in self.window and self.window[self.next].status == "ok":
            self.absorb(self.window.pop(self.next).value)
        if self.next not in self.window:
            self.span = self.width
            self.catch(then)
            return
        self.span = 1
        if self.window[self.next].status == "missing":
            then()
            return
        self.busy = False

    def absorb(self, segment: tuple) -> None:
        wal.apply(self.path, segment[2], self.env.step)
        self.next += 1
        self.meta.run("update me set next = ?", (self.next,))

    def consider(self) -> None:
        epoch, writer, until = self.manifest or (0, -1, 0)
        vacant = until < self.env.now() or writer == self.env.id
        if not vacant or self.env.rng.random() < 0.5:
            self.busy = False
            return
        claim = (epoch + 1, self.env.id, self.env.now() + LEASE)
        self.env.store.put("manifest", claim, lambda found: self.claimed(claim, found), version=self.version)

    def claimed(self, claim: tuple[int, int, int], found: Found) -> None:
        if found.status != "ok":
            self.busy = False
            return
        self.epoch = claim[0]
        self.manifest = claim
        self.version = found.version
        self.catch(self.fence)

    def fence(self) -> None:
        self.env.store.put(key(self.next), (self.epoch, self.uid, (), 0), self.fenced, absent=True)

    def fenced(self, found: Found) -> None:
        if found.status == "timeout":
            self.busy = False
            return
        if found.status == "conflict" and found.value[0] > self.epoch:
            self.busy = False
            return
        if found.status == "conflict" and found.value[1] != self.uid:
            self.catch(self.fence)
            return
        self.absorb((self.epoch, self.uid, (), 0))
        self.busy = False
        self.role = "writer"
        wal.remove(self.work)
        if self.path.exists():
            shutil.copyfile(self.path, self.work)
        self.db = self.env.db("work", file=True)
        create(self.db)
        self.offset = wal.HEADER
        self.flush()

    def renew(self) -> None:
        claim = (self.epoch, self.env.id, self.env.now() + LEASE)
        self.env.store.put("manifest", claim, self.renewed, version=self.version)

    def renewed(self, found: Found) -> None:
        mine = found.status == "conflict" and found.value[:2] == (self.epoch, self.env.id)
        if found.status == "ok" or mine:
            self.version = found.version
            return
        if found.status == "conflict" and self.role == "writer" and not self.flushing:
            self.retire()

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        if self.role != "writer":
            reply(Reply(False, hint=self.manifest[1] if self.manifest else None))
            return
        self.queue.append((txn, reply))
        self.flush()

    def flush(self) -> None:
        if self.role != "writer" or self.flushing:
            return
        batch, self.queue = self.queue, []
        results = [(execute if txn.read_only else transact)(self.db, txn.statements) for txn, reply in batch]
        commits, end = wal.read(self.work, self.offset)
        if not batch and not commits:
            return
        self.flushing = True
        self.made += 1
        self.batch = (batch, results, commits, end)
        self.ship()

    def ship(self) -> None:
        commits = self.batch[2]
        if not commits:
            self.env.store.get(key(self.next), self.probed)
            return
        segment = (self.epoch, self.uid, commits, self.made)
        self.env.store.put(key(self.next), segment, self.shipped, absent=self.env.bug != "no-fencing")

    def probed(self, found: Found) -> None:
        if found.status == "timeout":
            self.ship()
            return
        if found.status == "ok":
            self.deposed()
            return
        self.accept()

    def shipped(self, found: Found) -> None:
        if found.status == "timeout":
            self.env.store.get(key(self.next), self.resolved)
            return
        if found.status == "conflict" and not self.mine(found.value):
            self.deposed()
            return
        self.accept()

    def resolved(self, found: Found) -> None:
        if found.status == "timeout":
            self.env.store.get(key(self.next), self.resolved)
            return
        if found.status == "missing":
            self.ship()
            return
        if self.mine(found.value):
            self.accept()
            return
        self.deposed()

    def mine(self, segment: tuple) -> bool:
        return segment[1] == self.uid and segment[3] == self.made

    def accept(self) -> None:
        batch, results, commits, end = self.batch
        if commits:
            self.absorb((self.epoch, self.uid, commits, self.made))
            self.offset = end
        self.flushing = False
        for entry, result in zip(batch, results, strict=True):
            entry[1](Reply(True, result))
        self.flush()

    def deposed(self) -> None:
        batch = self.batch[0]
        self.retire()
        refuse(batch)

    def retire(self) -> None:
        self.role = "follower"
        self.flushing = False
        waiting, self.queue = self.queue, []
        self.env.close("work")
        wal.remove(self.work)
        self.db = None
        refuse(waiting)

    def snapshot(self) -> dict[str, list]:
        if not self.path.exists():
            return {table: [] for table in TABLES} | {"integrity": [("ok",)]}
        db = turbosqlite.connect(str(self.path))
        try:
            return dump(db)
        finally:
            db.close()


DESIGN = Design(
    name="fenced-writer",
    summary="page shipping with failover; a lease picks the writer, put-if-absent segments stop a stale one (SlateDB)",
    build=Node,
    claims=RAFT.claims,
    faults=frozenset({"partition", "crash", "clock", "network", "wipe"}),
    bugs={"no-fencing": Bug("segments are written without a condition", "set", "clock", "converge")},
)
