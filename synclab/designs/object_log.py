"""A shared log on object storage: nodes upload batches of statements and order them with conditional writes."""

from __future__ import annotations

from collections.abc import Callable

from synclab.designs.raft_statements import DESIGN as RAFT
from synclab.sim import MS, Bug, Design, Env, Found, Reply, Txn, answer
from synclab.tables import create, dump, execute, once

Waiting = tuple[Txn, Callable[[Reply], None]]
Batch = tuple[str, tuple[Txn, ...]]


def key(index: int) -> str:
    return f"log/{index:08d}"


class Node:
    interval = 100 * MS
    width = 16

    def __init__(self, env: Env) -> None:
        self.env = env
        self.db = env.db("state")
        if create(self.db):
            self.db.execute(
                "begin; create table me(next integer); insert into me values (0);"
                "create table batches(name text primary key); commit;"
            )
        self.next = self.db.value("select next from me")
        self.uid = f"{env.id}-{env.rng.getrandbits(32):08x}"
        self.made = 0
        self.queue: list[Waiting] = []
        self.reads: list[Waiting] = []
        self.covered: list[Waiting] = []
        self.inflight: dict[str, tuple[tuple[Txn, ...], list[Callable[[Reply], None]]]] = {}
        self.committing: str | None = None
        self.uploading = False
        self.pumping = False
        self.span = 1
        self.outstanding = 0
        self.window: dict[int, Batch | str] = {}
        env.timer(env.rng.randint(0, self.interval), self.tick)

    def receive(self, sender: int, message: tuple) -> None:
        return

    def tick(self) -> None:
        self.upload()
        self.pump()
        self.env.timer(self.interval, self.tick)

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        if txn.read_only:
            self.reads.append((txn, reply))
            self.pump()
            return
        self.queue.append((txn, reply))

    def upload(self) -> None:
        if self.uploading or self.committing or not self.queue:
            return
        self.made += 1
        name = f"batch/{self.uid}-{self.made}"
        self.inflight[name] = (tuple(txn for txn, reply in self.queue), [reply for txn, reply in self.queue])
        self.queue = []
        self.uploading = True
        self.send(name)

    def send(self, name: str) -> None:
        self.env.store.put(name, self.inflight[name][0], lambda found: self.uploaded(name, found))

    def uploaded(self, name: str, found: Found) -> None:
        if found.status != "ok":
            self.send(name)
            return
        self.uploading = False
        self.committing = name
        self.pump()

    def pump(self) -> None:
        if self.pumping:
            return
        self.pumping = True
        self.covered.extend(self.reads)
        self.reads.clear()
        self.window = {}
        self.outstanding = self.span
        for index in range(self.next, self.next + self.span):
            self.env.store.get(key(index), lambda found, index=index: self.entry(index, found))

    def entry(self, index: int, found: Found) -> None:
        if found.status != "ok":
            self.settle(index, found.status)
            return
        name = found.value
        if name in self.inflight:
            self.settle(index, (name, self.inflight[name][0]))
            return
        self.env.store.get(name, lambda got: self.settle(index, (name, got.value) if got.status == "ok" else "timeout"))

    def settle(self, index: int, outcome: Batch | str) -> None:
        self.window[index] = outcome
        self.outstanding -= 1
        while isinstance(self.window.get(self.next), tuple):
            self.apply(*self.window.pop(self.next))
        if self.outstanding:
            return
        self.pumping = False
        if not self.window:
            self.span = self.width
            self.pump()
            return
        self.span = 1
        if self.window.get(self.next) == "missing":
            self.idle()

    def idle(self) -> None:
        for txn, reply in self.covered:
            reply(Reply(True, execute(self.db, txn.statements)))
        self.covered.clear()
        name = self.committing
        if name:
            self.pumping = True
            guarded = self.env.bug != "blind-put"
            self.env.store.put(key(self.next), name, lambda found: self.committed(name, found), absent=guarded)
            return
        if self.reads:
            self.pump()

    def committed(self, name: str, found: Found) -> None:
        self.pumping = False
        if found.status == "ok" and self.committing == name:
            self.apply(name, self.inflight[name][0])
        if self.committing or self.reads:
            self.pump()

    def apply(self, name: str, payload: tuple[Txn, ...]) -> None:
        self.db.execute("begin")
        fresh = not self.db.value("select count(*) from batches where name = ?", (name,))
        results = [once(self.db, txn) for txn in payload] if fresh else []
        self.db.run("insert or ignore into batches values (?)", (name,))
        self.next += 1
        self.db.run("update me set next = ?", (self.next,))
        self.db.execute("commit")
        replies = self.inflight.pop(name, ((), []))[1]
        if self.committing == name:
            self.committing = None
        for reply, result in zip(replies, results, strict=False):
            reply(answer(result))

    def snapshot(self) -> dict[str, list]:
        return dump(self.db)


DESIGN = Design(
    name="object-log",
    summary="statement batches as files on object storage, ordered by put-if-absent log entries, no server (OpenData)",
    build=Node,
    claims=RAFT.claims | {"append": RAFT.claims["append"] | {"serializable"}},
    waive={"bucket": frozenset({"strict-serializable"})},
    faults=frozenset({"partition", "crash", "clock", "network", "wipe", "pause", "bucket"}),
    bugs={"blind-put": Bug("log entries are written without a condition", "set", "calm", "converge")},
)
