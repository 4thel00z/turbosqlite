"""Deterministic simulation: virtual time, a faulty network, skewed clocks, crashes and an object store."""

from __future__ import annotations

import heapq
import random
import shutil
import traceback
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

import turbosqlite

from synclab.bucket import Bucket, Found, opened, seal

MS = 1_000
SECOND = 1_000_000
EPOCH = 10**15

Statement = tuple[str, tuple]


class CrashError(Exception):
    """Raised inside a node when the nemesis kills it between two durable steps."""


@dataclass(frozen=True)
class Txn:
    id: int
    statements: tuple[Statement, ...]
    client: int = 0

    @property
    def read_only(self) -> bool:
        return all(sql.startswith("select") for sql, params in self.statements)


@dataclass(frozen=True)
class Reply:
    ok: bool
    results: tuple = ()
    hint: int | None = None


def answer(results: tuple | None) -> Reply:
    return Reply(bool(results), results or ())


class Node(Protocol):
    def receive(self, sender: int, message: tuple) -> None: ...

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None: ...

    def snapshot(self) -> dict[str, list]: ...


@dataclass(frozen=True)
class Bug:
    breaks: str
    workload: str
    profile: str
    check: str


@dataclass(frozen=True)
class Design:
    name: str
    summary: str
    build: Callable[[Env], Node]
    claims: dict[str, frozenset[str]]
    faults: frozenset[str]
    waive: dict[str, frozenset[str]] = field(default_factory=dict)
    nodes: int = 3
    sticky: bool = False
    spared: frozenset[int] = frozenset()
    loss_window: int = 0
    limit: int = 0
    bugs: dict[str, Bug] = field(default_factory=dict)

    def claimed(self, workload: str, faults: frozenset[str]) -> frozenset[str]:
        waived = frozenset().union(*(self.waive.get(fault, frozenset()) for fault in faults))
        return self.claims.get(workload, frozenset()) - waived


@dataclass
class Op:
    index: int
    process: int
    client: int
    call: tuple
    invoked: int
    node: int = -1
    status: str = "pending"
    completed: int = 0
    results: tuple = ()
    sent: int = 0
    refused: int = 0


@dataclass
class Outcome:
    ops: list[Op]
    snapshots: dict[int, dict[str, list]]
    panics: list[str]
    events: list[tuple[int, str]]
    wipes: list[tuple[int, int]]
    stats: Counter[str]


class Workload(Protocol):
    name: str

    def call(self, rng: random.Random, client: int, clients: int) -> tuple: ...

    def statements(self, call: tuple) -> tuple[Statement, ...]: ...

    def check(self, outcome: Outcome, design: Design) -> dict[str, list[str]]: ...


class Disk:
    def __init__(self, host: Host, db: turbosqlite.Connection) -> None:
        self.host = host
        self.db = db

    @property
    def in_transaction(self) -> bool:
        return self.db.in_transaction

    def all(self, sql: str, params: tuple = ()) -> list[tuple]:
        return self.db.all(sql, params)

    def one(self, sql: str, params: tuple = ()) -> tuple | None:
        return self.db.one(sql, params)

    def value(self, sql: str, params: tuple = ()) -> object:
        return self.db.value(sql, params)

    def run(self, sql: str, params: tuple = ()) -> int:
        self.host.step()
        return self.db.run(sql, params)

    def execute(self, script: str) -> None:
        self.host.step()
        self.db.execute(script)

    def close(self) -> None:
        self.db.close()


Database = turbosqlite.Connection | Disk


@dataclass
class Timer:
    active: bool = True

    def cancel(self) -> None:
        self.active = False


class StoreClient:
    def __init__(self, store: ObjectStore, host: Host, verify: bool) -> None:
        self.store = store
        self.host = host
        self.verify = verify

    def call(self, kind: str, operation: Callable[[], Found], done: Callable[[Found], None]) -> None:
        self.store.call(self.host, kind, operation, lambda found: done(opened(found, self.verify)))

    def get(self, key: str, done: Callable[[Found], None]) -> None:
        self.call("get", lambda: self.store.bucket.get(key), done)

    def put(
        self, key: str, value: object, done: Callable[[Found], None], absent: bool = False, version: int | None = None
    ) -> None:
        blob = seal(value)
        self.call("put", lambda: self.store.bucket.put(key, blob, absent, version), done)

    def delete(self, key: str, done: Callable[[Found], None]) -> None:
        self.call("delete", lambda: self.store.bucket.delete(key), done)

    def list(self, prefix: str, done: Callable[[Found], None]) -> None:
        self.call("list", lambda: self.store.bucket.list(prefix), done)


class ObjectStore:
    timeout = SECOND

    def __init__(self, sim: Sim) -> None:
        self.sim = sim
        self.bucket = Bucket(sim.rng, lambda: sim.now)
        self.blocked: set[int] = set()
        self.loss = 0.0

    def unreachable(self, host: Host) -> bool:
        return host.id in self.blocked or self.sim.rng.random() < self.loss

    def call(self, host: Host, kind: str, operation: Callable[[], Found], done: Callable[[Found], None]) -> None:
        sim = self.sim
        boot = host.boot
        host.step()
        sim.stats[f"store {kind}"] += 1

        def finish(found: Found, delay: int) -> None:
            sim.schedule(delay, lambda: sim.guard(host, boot, lambda: done(found)))

        def arrive() -> None:
            found = operation()
            if self.unreachable(host):
                finish(Found("timeout"), self.timeout)
                return
            finish(found, sim.rng.randint(2 * MS, 20 * MS))

        if kind == "put" and host.stall:
            host.frozen = sim.now + host.stall
            host.stall = 0
        if self.unreachable(host):
            finish(Found("timeout"), self.timeout)
            if sim.rng.random() < 0.5:
                sim.schedule(sim.rng.randint(self.timeout, 3 * self.timeout), operation)
            return
        sim.schedule(sim.rng.randint(2 * MS, 20 * MS), arrive)


class Env:
    def __init__(self, sim: Sim, host: Host) -> None:
        self.sim = sim
        self.host = host
        self.id = host.id
        self.size = len(sim.hosts)
        self.peers = [other for other in range(self.size) if other != host.id]
        self.rng = sim.rng
        self.bug = sim.bug
        self.store = StoreClient(sim.store, host, sim.bug != "no-checksum")
        self.boot = host.boot

    def now(self) -> int:
        return EPOCH + self.sim.now + self.host.skew

    def send(self, to: int, message: tuple) -> None:
        self.host.step()
        self.sim.send(self.host.id, to, message)

    def step(self) -> None:
        self.host.step()

    def timer(self, delay: int, action: Callable[[], None]) -> Timer:
        return self.sim.schedule(delay, lambda: self.sim.guard(self.host, self.boot, action))

    def db(self, name: str, file: bool = False) -> Disk:
        if name in self.host.dbs:
            return self.host.dbs[name]
        db = turbosqlite.connect(str(self.path(name)) if file else ":memory:")
        if file:
            db.execute("pragma wal_autocheckpoint = 0")
        self.host.dbs[name] = Disk(self.host, db)
        return self.host.dbs[name]

    def close(self, name: str) -> None:
        if name not in self.host.dbs:
            return
        self.host.dbs.pop(name).close()

    def path(self, name: str) -> Path:
        return self.host.dir / f"{name}.db"


class Host:
    def __init__(self, sim: Sim, id: int) -> None:
        self.sim = sim
        self.id = id
        self.alive = False
        self.boot = 0
        self.skew = 0
        self.fuse = 0
        self.frozen = 0
        self.stall = 0
        self.dbs: dict[str, Disk] = {}
        self.node: Node | None = None
        self.dir = sim.root / f"n{id}"

    def start(self) -> None:
        if self.alive:
            return
        self.boot += 1
        self.alive = True
        self.frozen = 0
        self.dir.mkdir(parents=True, exist_ok=True)
        self.sim.guard(self, self.boot, self.build)

    def build(self) -> None:
        self.node = self.sim.design.build(Env(self.sim, self))

    def capture(self, snapshots: dict[int, dict[str, list]]) -> Callable[[], None]:
        return lambda: snapshots.update({self.id: self.node.snapshot()})

    def step(self) -> None:
        if not self.fuse:
            return
        self.fuse -= 1
        if not self.fuse:
            raise CrashError

    def crash(self) -> None:
        self.alive = False
        self.node = None
        self.fuse = 0
        self.frozen = 0
        self.stall = 0
        for disk in self.dbs.values():
            if disk.in_transaction:
                disk.db.execute("rollback")

    def wipe(self) -> None:
        self.crash()
        for db in self.dbs.values():
            db.close()
        self.dbs.clear()
        shutil.rmtree(self.dir, ignore_errors=True)


class Client:
    attempts = 3

    def __init__(self, sim: Sim, id: int) -> None:
        self.sim = sim
        self.id = id
        self.process = id
        self.hint: int | None = None

    def route(self, txn: Txn) -> int:
        sim = self.sim
        nodes = len(sim.hosts)
        if sim.design.sticky:
            return self.id % nodes
        if txn.read_only and sim.rng.random() < 0.5:
            return sim.rng.randrange(nodes)
        if self.hint is None:
            self.hint = sim.rng.randrange(nodes)
        return self.hint

    def step(self) -> None:
        sim = self.sim
        if sim.now >= sim.stop:
            return
        call = sim.workload.call(sim.rng, self.id, len(sim.clients))
        op = Op(len(sim.ops), self.process, self.id, call, sim.now)
        sim.ops.append(op)
        txn = Txn(op.index, sim.workload.statements(call), self.id)
        sim.schedule(sim.timeout, lambda: self.expire(op))
        self.attempt(op, txn)

    def attempt(self, op: Op, txn: Txn) -> None:
        sim = self.sim
        if op.status != "pending" or op.sent == self.attempts:
            return
        op.sent += 1
        host = sim.hosts[self.route(txn)]
        retry = sim.schedule(sim.rng.randint(*sim.patience), lambda: self.attempt(op, txn))
        if not host.alive:
            self.answered(op, txn, retry, host.id, Reply(False))
            return
        node = host.node
        sim.guard(
            host, host.boot, lambda: node.submit(txn, lambda reply: self.answered(op, txn, retry, host.id, reply))
        )

    def answered(self, op: Op, txn: Txn, retry: Timer, node: int, reply: Reply) -> None:
        sim = self.sim
        if op.status != "pending":
            return
        if reply.ok:
            op.node = node
            op.results = reply.results
            self.hint = self.hint if txn.read_only else node
            self.finish(op, "ok")
            return
        op.refused += 1
        self.hint = reply.hint
        retry.cancel()
        if op.sent < self.attempts:
            sim.schedule(sim.rng.randint(*sim.backoff), lambda: self.attempt(op, txn))
            return
        if op.refused == op.sent:
            self.finish(op, "fail")

    def finish(self, op: Op, status: str) -> None:
        sim = self.sim
        op.status = status
        op.completed = sim.now
        sim.stats["attempts"] += op.sent
        sim.schedule(sim.rng.randint(*sim.think), self.step)

    def expire(self, op: Op) -> None:
        if op.status != "pending":
            return
        self.process += len(self.sim.clients)
        self.hint = None
        self.finish(op, "info")


class Nemesis:
    def __init__(self, sim: Sim, faults: frozenset[str]) -> None:
        self.sim = sim
        self.faults = sorted(faults)

    def note(self, text: str) -> None:
        self.sim.events.append((self.sim.now, text))

    def tick(self) -> None:
        sim = self.sim
        if sim.now >= sim.calm or not self.faults:
            return
        getattr(self, sim.rng.choice(self.faults))()
        sim.schedule(sim.rng.randint(SECOND // 2, 3 * SECOND), self.tick)

    def partition(self) -> None:
        sim = self.sim
        rng = sim.rng
        sim.blocked.clear()
        sim.store.blocked.clear()
        if rng.random() < 0.3:
            self.note("partition healed")
            return
        nodes = list(range(len(sim.hosts)))
        rng.shuffle(nodes)
        cut = nodes[: rng.randint(1, max(1, len(nodes) // 2))]
        rest = [node for node in nodes if node not in cut]
        oneway = rng.random() < 0.2
        sim.blocked.update((a, b) for a in cut for b in rest)
        if not oneway:
            sim.blocked.update((b, a) for a in cut for b in rest)
            sim.store.blocked.update(node for node in cut if rng.random() < 0.6)
        self.note(f"partition {sorted(cut)} | {sorted(rest)} oneway={oneway} storeless={sorted(sim.store.blocked)}")

    def crash(self) -> None:
        sim = self.sim
        alive = [host for host in sim.hosts if host.alive]
        if not alive:
            return
        host = sim.rng.choice(alive)
        if sim.rng.random() < 0.5:
            host.fuse = sim.rng.randint(1, 40)
            self.note(f"crash n{host.id} after {host.fuse} more durable steps")
            return
        self.note(f"crash n{host.id}")
        sim.crashed(host)

    def clock(self) -> None:
        sim = self.sim
        host = sim.rng.choice(sim.hosts)
        jump = sim.rng.choice([sim.rng.randint(MS, 500 * MS), sim.rng.randint(SECOND, 300 * SECOND)])
        host.skew = sim.rng.choice([0, host.skew + jump, host.skew - jump])
        self.note(f"clock n{host.id} skew {host.skew / SECOND:+.3f}s")

    def network(self) -> None:
        sim = self.sim
        sim.loss = sim.rng.choice([0.0, 0.05, 0.2])
        sim.duplicate = sim.rng.choice([0.0, 0.1])
        sim.slow = sim.rng.random() < 0.5
        sim.store.loss = sim.rng.choice([0.0, 0.1])
        self.note(f"network loss={sim.loss} duplicate={sim.duplicate} slow={sim.slow} store loss={sim.store.loss}")

    def pause(self) -> None:
        sim = self.sim
        alive = [host for host in sim.hosts if host.alive]
        if not alive:
            return
        host = sim.rng.choice(alive)
        length = sim.rng.randint(SECOND // 5, 6 * SECOND)
        if "bucket" in sim.design.faults and sim.rng.random() < 0.5:
            host.stall = length
            self.note(f"pause n{host.id} for {length / SECOND:.3f}s after its next put")
            return
        host.frozen = sim.now + length
        self.note(f"pause n{host.id} for {length / SECOND:.3f}s")

    def bucket(self) -> None:
        sim = self.sim
        bucket = sim.store.bucket
        bucket.stale = sim.rng.choice([0.0, 0.3])
        bucket.echo = sim.rng.choice([0.0, 0.2])
        bucket.rot = sim.rng.choice([0.0, 0.1])
        self.note(f"bucket stale={bucket.stale} echo={bucket.echo} rot={bucket.rot}")

    def split(self) -> None:
        sim = self.sim
        sim.store.bucket.split = sim.rng.choice([0.0, 0.5])
        self.note(f"bucket split={sim.store.bucket.split}")

    def wipe(self) -> None:
        sim = self.sim
        host = sim.rng.choice([host for host in sim.hosts if host.id not in sim.design.spared])
        host.wipe()
        sim.wipes.append((sim.now, host.id))
        self.note(f"wipe n{host.id}")
        sim.schedule(sim.rng.randint(SECOND // 5, 3 * SECOND), host.start)

    def corrupt(self) -> None:
        sim = self.sim
        alive = [host for host in sim.hosts if host.alive and hasattr(host.node, "corrupt")]
        if not alive:
            return
        host = sim.rng.choice(alive)
        node = host.node
        sim.guard(host, host.boot, lambda: self.note(f"corrupt n{host.id} {node.corrupt(sim.rng)}"))

    def heal(self) -> None:
        sim = self.sim
        sim.blocked.clear()
        sim.store.blocked.clear()
        sim.loss = 0.0
        sim.duplicate = 0.0
        sim.slow = False
        sim.store.loss = 0.0
        sim.store.bucket.calm()
        for host in sim.hosts:
            host.fuse = 0
            host.stall = 0
            host.start()
        self.note("healed")


class Sim:
    timeout = 3 * SECOND
    think = (5 * MS, 50 * MS)
    patience = (400 * MS, 1200 * MS)
    backoff = (20 * MS, 120 * MS)
    budget = 3_000_000

    def __init__(
        self,
        design: Design,
        workload: Workload,
        faults: frozenset[str],
        seed: int,
        root: Path,
        duration: int = 30 * SECOND,
        quiet: int = 20 * SECOND,
        clients: int = 5,
        bug: str | None = None,
        strict: bool = False,
    ) -> None:
        self.design = design
        self.workload = workload
        self.rng = random.Random(seed)
        self.root = root
        self.bug = bug
        self.strict = strict
        self.now = 0
        self.sequence = 0
        self.queue: list[tuple[int, int, Timer, Callable[[], None]]] = []
        self.calm = duration - min(5 * SECOND, duration // 3)
        self.stop = duration
        self.end = duration + quiet
        self.blocked: set[tuple[int, int]] = set()
        self.loss = 0.0
        self.duplicate = 0.0
        self.slow = False
        self.ops: list[Op] = []
        self.panics: list[str] = []
        self.events: list[tuple[int, str]] = []
        self.wipes: list[tuple[int, int]] = []
        self.stats: Counter[str] = Counter()
        self.store = ObjectStore(self)
        self.hosts = [Host(self, id) for id in range(design.nodes)]
        self.clients = [Client(self, id) for id in range(clients)]
        self.nemesis = Nemesis(self, faults)

    def schedule(self, delay: int, action: Callable[[], None]) -> Timer:
        timer = Timer()
        self.sequence += 1
        heapq.heappush(self.queue, (self.now + delay, self.sequence, timer, action))
        return timer

    def guard(self, host: Host, boot: int, action: Callable[[], None]) -> None:
        if not host.alive or host.boot != boot:
            return
        if host.frozen > self.now:
            self.schedule(host.frozen - self.now, lambda: self.guard(host, boot, action))
            return
        try:
            action()
        except CrashError:
            self.crashed(host)
        except Exception:
            if self.strict:
                raise
            self.panics.append(f"n{host.id} at {self.now / SECOND:.3f}s\n{traceback.format_exc()}")
            host.crash()
            self.schedule(SECOND, host.start)

    def crashed(self, host: Host) -> None:
        host.crash()
        self.stats["crashes"] += 1
        self.schedule(self.rng.randint(SECOND // 5, 5 * SECOND), host.start)

    def latency(self) -> int:
        if self.slow and self.rng.random() < 0.2:
            return self.rng.randint(20 * MS, 300 * MS)
        return self.rng.randint(200, 3 * MS)

    def send(self, sender: int, to: int, message: tuple) -> None:
        self.stats["messages"] += 1
        if (sender, to) in self.blocked or self.rng.random() < self.loss:
            return
        copies = 2 if self.rng.random() < self.duplicate else 1
        for delay in [self.latency() for copy in range(copies)]:
            self.schedule(delay, lambda: self.deliver(sender, to, message))

    def deliver(self, sender: int, to: int, message: tuple) -> None:
        if (sender, to) in self.blocked:
            return
        host = self.hosts[to]
        node = host.node
        self.guard(host, host.boot, lambda: node.receive(sender, message))

    def advance(self, until: int) -> None:
        handled = 0
        while self.queue and self.queue[0][0] <= until and handled < self.budget:
            due = heapq.heappop(self.queue)
            self.now = due[0]
            handled += 1
            if due[2].active:
                due[3]()
        if handled == self.budget:
            self.panics.append(f"stopped at {self.now / SECOND:.3f}s after {handled} events: the nodes never go quiet")
        self.now = until

    def run(self) -> Outcome:
        for host in self.hosts:
            host.start()
        for client in self.clients:
            self.schedule(self.rng.randint(0, 50 * MS), client.step)
        self.schedule(self.rng.randint(SECOND // 2, 2 * SECOND), self.nemesis.tick)
        self.schedule(self.calm, self.nemesis.heal)
        self.advance(self.end)
        snapshots: dict[int, dict[str, list]] = {}
        for host in self.hosts:
            host.start()
            self.guard(host, host.boot, host.capture(snapshots))
        self.stats.update(Counter(f"ops {op.status}" for op in self.ops))
        self.stats["objects"], self.stats["object bytes"] = self.store.bucket.held()
        for host in self.hosts:
            host.wipe()
        return Outcome(self.ops, snapshots, self.panics, self.events, self.wipes, self.stats)
