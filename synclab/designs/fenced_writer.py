"""Page shipping with failover: any node can take the writer lease, and put-if-absent segments keep one history."""

from __future__ import annotations

import hashlib
import shutil
from collections.abc import Callable

import turbosqlite

from synclab import wal
from synclab.designs.raft_statements import DESIGN as RAFT
from synclab.sim import MS, SECOND, Bug, Design, Disk, Env, Found, Reply, Txn, answer
from synclab.tables import TABLES, create, dump, transact

LEASE = 2 * SECOND
Waiting = tuple[Txn, Callable[[Reply], None]]
Manifest = tuple[int, int, int, int, int]
Segment = tuple[int, int, tuple, int, int]
START: Manifest = (0, -1, 0, 0, 0)


def key(index: int) -> str:
    return f"seg/{index:08d}"


def picture(index: int) -> str:
    return f"snap/{index:08d}"


def number(name: str) -> int:
    return int(name.rsplit("/", 1)[1])


def chained(link: int, segment: Segment) -> int:
    text = f"{link}:{segment[0]}:{segment[1]}:{segment[3]}"
    return int.from_bytes(hashlib.blake2b(text.encode(), digest_size=7).digest(), "big")


def refuse(waiting: list[Waiting]) -> None:
    for entry in waiting:
        entry[1](Reply(False))


def ignore(found: Found) -> None:
    return


class Node:
    """The manifest is (epoch, writer, lease end, floor, kept): a snapshot exists at floor, segments from kept on.

    A segment is (epoch, writer uid, commits, batch number, link). The link names the segment before it, so a
    node that applied a different segment at some index notices at the next one and restores from the snapshot.
    """

    poll = 200 * MS
    width = 16
    every = 16
    sweep = 25

    def __init__(self, env: Env) -> None:
        self.env = env
        self.meta = env.db("meta")
        if not self.meta.value("select count(*) from sqlite_master"):
            self.meta.execute(
                "begin; create table me(next integer, link integer, restoring integer);"
                "insert into me values (0, 0, 0); create table fences(idx integer primary key); commit;"
            )
        self.next, self.link, self.restoring = self.meta.one("select next, link, restoring from me")
        self.path = env.path("state")
        self.work = env.path("work")
        env.close("work")
        wal.remove(self.work)
        self.uid = env.rng.getrandbits(48)
        self.role = "follower"
        self.epoch = 0
        self.version = 0
        self.manifest: Manifest = START
        self.busy = False
        self.snapping = False
        self.ousted = False
        self.span = 1
        self.outstanding = 0
        self.window: dict[int, Found] = {}
        self.db: Disk | None = None
        self.queue: list[Waiting] = []
        self.flushing = False
        self.offset = wal.HEADER
        self.made = 0
        self.ticks = 0
        self.batch: tuple[list[Waiting], list[tuple | None], tuple[wal.Commit, ...], int] = ([], [], (), 0)
        env.timer(env.rng.randint(0, self.poll), self.tick)

    def receive(self, sender: int, message: tuple) -> None:
        return

    def tick(self) -> None:
        self.env.timer(self.poll, self.tick)
        self.ticks += 1
        if self.role == "writer":
            if not self.ticks % 3:
                self.renew()
            if not self.ticks % self.sweep:
                self.clean()
            self.snap()
            return
        if self.busy:
            return
        self.busy = True
        self.env.store.get("manifest", self.looked)

    def looked(self, found: Found) -> None:
        if found.status == "timeout":
            self.busy = False
            return
        self.manifest = found.value or START
        self.version = found.version
        floor, kept = self.manifest[3:]
        if self.restoring or self.next < kept or (floor and not self.next):
            self.restore(floor)
            return
        self.catch(self.consider)

    def restore(self, floor: int) -> None:
        self.restoring = 1
        self.meta.run("update me set restoring = 1")
        if not floor:
            self.install(0, 0, (), b"")
            return
        self.env.store.get(picture(floor), self.pictured)

    def pictured(self, found: Found) -> None:
        if found.status != "ok":
            self.busy = False
            return
        self.install(*found.value)

    def install(self, index: int, link: int, fences: tuple[int, ...], content: bytes) -> None:
        wal.remove(self.path)
        if content:
            self.env.step()
            self.path.write_bytes(content)
        self.meta.execute("begin")
        self.meta.run("delete from fences")
        for fence in fences:
            self.meta.run("insert into fences values (?)", (fence,))
        self.meta.run("update me set next = ?, link = ?, restoring = 0", (index, link))
        self.meta.execute("commit")
        self.next, self.link, self.restoring = index, link, 0
        self.busy = False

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
            if not self.absorb(self.window.pop(self.next).value):
                self.restoring = 1
                self.meta.run("update me set restoring = 1")
                self.busy = False
                return
        if self.next not in self.window:
            self.span = self.width
            self.catch(then)
            return
        self.span = 1
        if self.window[self.next].status == "missing":
            then()
            return
        self.busy = False

    def absorb(self, segment: Segment) -> bool:
        if segment[4] != self.link:
            return False
        wal.apply(self.path, segment[2], self.env.step)
        if not segment[2] and not segment[3]:
            self.meta.run("insert or ignore into fences values (?)", (self.next,))
        self.link = chained(self.link, segment)
        self.next += 1
        self.meta.run("update me set next = ?, link = ?", (self.next, self.link))
        return True

    def consider(self) -> None:
        epoch, writer, until, floor, kept = self.manifest
        vacant = until < self.env.now() or writer == self.env.id
        if not vacant or self.env.rng.random() < 0.5:
            self.busy = False
            return
        claim = (epoch + 1, self.env.id, self.env.now() + LEASE, floor, kept)
        self.env.store.put("manifest", claim, lambda found: self.claimed(claim, found), version=self.version)

    def claimed(self, claim: Manifest, found: Found) -> None:
        echoed = found.status == "conflict" and found.value == claim
        if found.status != "ok" and not echoed:
            self.busy = False
            return
        self.epoch = claim[0]
        self.manifest = claim
        self.version = found.version
        self.catch(self.fence)

    def fence(self) -> None:
        self.env.store.put(key(self.next), (self.epoch, self.uid, (), 0, self.link), self.fenced, absent=True)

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
        if self.env.bug == "no-confirm":
            self.settled(self.manifest, Found("ok", version=self.version))
            return
        self.stamp(*self.manifest[3:], self.settled)

    def settled(self, claim: Manifest, found: Found) -> None:
        self.busy = False
        if found.status == "timeout" or not self.held(claim, found):
            return
        self.absorb((self.epoch, self.uid, (), 0, self.link))
        self.role = "writer"
        self.ousted = False
        wal.remove(self.work)
        if self.path.exists():
            shutil.copyfile(self.path, self.work)
        self.db = self.env.db("work", file=True)
        create(self.db)
        self.offset = wal.HEADER
        self.flush()

    def stamp(self, floor: int, kept: int, done: Callable[[Manifest, Found], None]) -> None:
        claim = (self.epoch, self.env.id, self.env.now() + LEASE, floor, kept)
        self.env.store.put("manifest", claim, lambda found: done(claim, found), version=self.version)

    def held(self, claim: Manifest, found: Found) -> bool:
        if found.status == "ok":
            self.manifest = claim
            self.version = found.version
            return True
        if found.status != "conflict" or found.value[:2] != (self.epoch, self.env.id):
            self.ousted = found.status == "conflict"
            return False
        self.manifest = found.value
        self.version = found.version
        return True

    def renew(self) -> None:
        self.stamp(*self.manifest[3:], self.renewed)

    def renewed(self, claim: Manifest, found: Found) -> None:
        if found.status == "timeout" or self.held(claim, found):
            return
        self.leave()

    def leave(self) -> None:
        if self.role == "writer" and not self.flushing:
            self.retire()

    def snap(self) -> None:
        if self.snapping or self.ousted or self.next - self.manifest[3] < self.every:
            return
        self.snapping = True
        index = self.next
        fences = tuple(row[0] for row in self.meta.all("select idx from fences order by idx"))
        content = self.path.read_bytes() if self.path.exists() else b""
        body = (index, self.link, fences, content)
        self.env.store.put(picture(index), body, lambda found: self.snapped(index, found), absent=True)

    def snapped(self, index: int, found: Found) -> None:
        if found.status == "timeout" or self.role != "writer":
            self.snapping = False
            return
        self.stamp(index, self.manifest[3], lambda claim, found: self.floored(index, claim, found))

    def floored(self, index: int, claim: Manifest, found: Found) -> None:
        if found.status != "timeout" and self.held(claim, found) and self.manifest[3] < index:
            self.snapped(index, found)
            return
        self.snapping = False
        if found.status == "timeout":
            return
        if self.manifest[3] == index:
            self.clean()
            return
        self.leave()

    def clean(self) -> None:
        kept = self.manifest[4]
        if not kept or self.env.bug == "no-sweep":
            return
        self.env.store.list("seg/", lambda found: self.swept(found, kept))
        self.env.store.list("snap/", lambda found: self.swept(found, kept))

    def swept(self, found: Found, kept: int) -> None:
        if found.status != "ok":
            return
        fences = {row[0] for row in self.meta.all("select idx from fences")}
        if self.env.bug == "drop-fences":
            fences = set()
        for name in found.keys:
            if number(name) >= kept or (name.startswith("seg/") and number(name) in fences):
                continue
            self.env.store.delete(name, ignore)

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        if self.role != "writer":
            reply(Reply(False, hint=self.manifest[1] if self.manifest[1] >= 0 else None))
            return
        self.queue.append((txn, reply))
        self.flush()

    def flush(self) -> None:
        if self.role != "writer" or self.flushing:
            return
        batch, self.queue = self.queue, []
        results = [transact(self.db, txn, self.env.bug == "replay") for txn, reply in batch]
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
            self.stamp(*self.manifest[3:], self.confirmed)
            return
        segment = (self.epoch, self.uid, commits, self.made, self.link)
        self.env.store.put(key(self.next), segment, self.shipped, absent=self.env.bug != "no-fencing")

    def confirmed(self, claim: Manifest, found: Found) -> None:
        if found.status == "timeout":
            self.ship()
            return
        if self.held(claim, found):
            self.accept()
            return
        self.deposed()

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
            self.absorb((self.epoch, self.uid, commits, self.made, self.link))
            self.offset = end
        self.flushing = False
        for entry, result in zip(batch, results, strict=True):
            entry[1](answer(result))
        if self.ousted:
            self.retire()
            return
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
    claims={workload: claims | {"compact"} for workload, claims in RAFT.claims.items()},
    faults=frozenset({"partition", "crash", "clock", "network", "wipe", "pause", "bucket"}),
    limit=160,
    bugs={
        "no-fencing": Bug("segments are written without a condition", "set", "pause", "no-lost"),
        "replay": Bug("a request that a client sends again is run again", "append", "partition", "no-dup"),
        "no-confirm": Bug("a new writer does not check the manifest after its fence", "set", "pause", "no-lost"),
        "drop-fences": Bug("old fence segments are deleted with the rest", "set", "pause", "no-lost"),
        "no-sweep": Bug("segments below the snapshot are never deleted", "set", "calm", "compact"),
        "no-checksum": Bug("objects are read without checking their checksum", "set", "bucket", "panic-free"),
    },
)
