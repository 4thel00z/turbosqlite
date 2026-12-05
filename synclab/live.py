"""Real processes and sockets: every node is an OS process, killed with SIGKILL and frozen with SIGSTOP."""

from __future__ import annotations

import argparse
import asyncio
import itertools
import os
import pickle
import random
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time
import traceback
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import turbosqlite

from synclab.__main__ import explain, report
from synclab.bucket import Bucket, Found, opened, seal
from synclab.designs import DESIGNS
from synclab.run import Case, Verdict, active, weigh
from synclab.sim import MS, SECOND, Design, Op, Outcome, Reply, Txn, Workload
from synclab.tables import TABLES
from synclab.workloads import WORKLOADS

HOST = "127.0.0.1"
HOME = Path(__file__).resolve().parent.parent
PANIC = 3


def frame(value: object) -> bytes:
    body = pickle.dumps(value, protocol=5)
    return struct.pack(">I", len(body)) + body


async def framed(reader: asyncio.StreamReader) -> object:
    size = struct.unpack(">I", await reader.readexactly(4))[0]
    return pickle.loads(await reader.readexactly(size))


def micros() -> int:
    return time.monotonic_ns() // 1000


class Handle:
    def __init__(self, handle: asyncio.TimerHandle) -> None:
        self.handle = handle

    def cancel(self) -> None:
        self.handle.cancel()


class LiveStore:
    timeout = 1.0

    def __init__(self, env: LiveEnv, writer: asyncio.StreamWriter, verify: bool) -> None:
        self.env = env
        self.writer = writer
        self.verify = verify
        self.pending: dict[int, Callable[[Found], None]] = {}
        self.sent = itertools.count(1)

    def call(self, kind: str, arguments: tuple, done: Callable[[Found], None]) -> None:
        request = next(self.sent)
        self.pending[request] = done
        self.writer.write(frame((request, kind, arguments)))
        self.env.loop.call_later(self.timeout, self.arrived, request, Found("timeout"))

    def arrived(self, request: int, found: Found) -> None:
        done = self.pending.pop(request, None)
        if done:
            done(opened(found, self.verify))

    def get(self, key: str, done: Callable[[Found], None]) -> None:
        self.call("get", (key,), done)

    def put(
        self, key: str, value: object, done: Callable[[Found], None], absent: bool = False, version: int | None = None
    ) -> None:
        self.call("put", (key, seal(value), absent, version), done)

    def delete(self, key: str, done: Callable[[Found], None]) -> None:
        self.call("delete", (key,), done)

    def list(self, prefix: str, done: Callable[[Found], None]) -> None:
        self.call("list", (prefix,), done)


class LiveEnv:
    def __init__(self, args: argparse.Namespace, loop: asyncio.AbstractEventLoop, switch: asyncio.StreamWriter) -> None:
        self.loop = loop
        self.switch = switch
        self.id = args.id
        self.size = args.size
        self.peers = [other for other in range(args.size) if other != args.id]
        self.rng = random.Random(f"{args.seed}:{args.id}:{args.boot}")
        self.bug = args.bug
        self.boot = args.boot
        self.dir = Path(args.dir)
        self.skew = 0
        self.dbs: dict[str, turbosqlite.Connection] = {}
        self.store: LiveStore | None = None
        self.node: object = None

    def now(self) -> int:
        return time.time_ns() // 1000 + self.skew

    def send(self, to: int, message: tuple) -> None:
        self.switch.write(frame(("send", to, message)))

    def step(self) -> None:
        return

    def timer(self, delay: int, action: Callable[[], None]) -> Handle:
        return Handle(self.loop.call_later(delay / SECOND, action))

    def db(self, name: str, file: bool = False) -> turbosqlite.Connection:
        if name in self.dbs:
            return self.dbs[name]
        self.dbs[name] = turbosqlite.connect(str(self.path(name)))
        if file:
            self.dbs[name].execute("pragma wal_autocheckpoint = 0")
        return self.dbs[name]

    def close(self, name: str) -> None:
        if name in self.dbs:
            self.dbs.pop(name).close()

    def path(self, name: str) -> Path:
        return self.dir / f"{name}.db"


def panic(loop: asyncio.AbstractEventLoop, context: dict) -> None:
    failure = context.get("exception")
    if failure:
        traceback.print_exception(failure)
    print(context.get("message"), file=sys.stderr, flush=True)
    os._exit(PANIC)


async def answers(reader: asyncio.StreamReader, store: LiveStore) -> None:
    while True:
        request, found = await framed(reader)
        store.arrived(request, found)


async def deliveries(reader: asyncio.StreamReader, env: LiveEnv) -> None:
    node = env.node
    while True:
        kind, *rest = await framed(reader)
        if kind == "deliver":
            node.receive(*rest)
        if kind == "skew":
            env.skew = rest[0]
        if kind == "corrupt" and hasattr(node, "corrupt"):
            node.corrupt(random.Random(rest[0]))


async def requests(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, env: LiveEnv) -> None:
    node = env.node

    def reply(request: int, value: object) -> None:
        if not writer.is_closing():
            writer.write(frame((request, value)))

    try:
        while True:
            kind, request, *rest = await framed(reader)
            if kind == "submit":
                node.submit(rest[0], lambda found, request=request: reply(request, found))
            if kind == "snapshot":
                reply(request, node.snapshot())
    except (asyncio.IncompleteReadError, ConnectionError):
        writer.close()


async def serve(args: argparse.Namespace) -> None:
    loop = asyncio.get_running_loop()
    switch_reader, switch = await asyncio.open_connection(HOST, args.switch)
    bucket_reader, bucket = await asyncio.open_connection(HOST, args.bucket)
    bucket.write(frame(args.id))
    env = LiveEnv(args, loop, switch)
    env.store = LiveStore(env, bucket, args.bug != "no-checksum")
    loop.set_exception_handler(panic)
    server = await asyncio.start_server(lambda reader, writer: requests(reader, writer, env), HOST, 0)
    switch.write(frame(("hello", args.id, server.sockets[0].getsockname()[1])))
    env.node = DESIGNS[args.design].build(env)
    await asyncio.gather(answers(bucket_reader, env.store), deliveries(switch_reader, env))


def node_main(arguments: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="synclab.live node")
    parser.add_argument("--design", required=True)
    parser.add_argument("--id", type=int, required=True)
    parser.add_argument("--size", type=int, required=True)
    parser.add_argument("--dir", required=True)
    parser.add_argument("--switch", type=int, required=True)
    parser.add_argument("--bucket", type=int, required=True)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--boot", type=int, default=1)
    parser.add_argument("--bug")
    try:
        asyncio.run(serve(parser.parse_args(arguments)))
    except (asyncio.IncompleteReadError, ConnectionError):
        return 0
    return 0


@dataclass
class Proc:
    id: int
    dir: Path
    process: subprocess.Popen | None = None
    writer: asyncio.StreamWriter | None = None
    port: int = 0
    boot: int = 0
    frozen: bool = False


@dataclass
class Link:
    port: int
    writer: asyncio.StreamWriter
    task: asyncio.Task = field(repr=False)


class Live:
    timeout = 3.0
    think = (0.005, 0.05)
    patience = (0.4, 1.2)
    backoff = (0.02, 0.12)
    attempts = 3
    clients = 5
    patient = 30.0

    def __init__(
        self,
        design: Design,
        workload: Workload,
        faults: frozenset[str],
        seed: int,
        root: Path,
        duration: float,
        quiet: float,
        bug: str | None,
    ) -> None:
        self.design = design
        self.workload = workload
        self.faults = sorted(faults)
        self.seed = seed
        self.root = root
        self.bug = bug
        self.rng = random.Random(seed)
        self.calm = duration - min(5.0, duration / 3)
        self.stop = duration
        self.end = duration + quiet
        self.started = micros()
        self.bucket = Bucket(self.rng, micros)
        self.procs = [Proc(id, root / f"n{id}") for id in range(design.nodes)]
        self.blocked: set[tuple[int, int]] = set()
        self.storeless: set[int] = set()
        self.loss = 0.0
        self.duplicate = 0.0
        self.slow = False
        self.store_loss = 0.0
        self.ops: list[Op] = []
        self.panics: list[str] = []
        self.events: list[tuple[int, str]] = []
        self.wipes: list[tuple[int, int]] = []
        self.stats: Counter[str] = Counter()
        self.waiting: dict[int, Callable[[object], None]] = {}
        self.sent = itertools.count(1)
        self.links: dict[tuple[int, int], Link] = {}
        self.hints: dict[int, int | None] = {}
        self.processes = {client: client for client in range(self.clients)}
        self.loop = asyncio.get_running_loop()
        self.ports = (0, 0)

    def clock(self) -> int:
        return micros() - self.started

    def seconds(self) -> float:
        return self.clock() / SECOND

    def note(self, text: str) -> None:
        self.events.append((self.clock(), text))

    def later(self, delay: float, action: Callable[[], None]) -> None:
        self.loop.call_later(delay, action)

    def start(self, proc: Proc) -> None:
        if proc.process:
            return
        proc.boot += 1
        proc.dir.mkdir(parents=True, exist_ok=True)
        command = [sys.executable, "-m", "synclab.live", "node", "--design", self.design.name]
        command += ["--id", str(proc.id), "--size", str(len(self.procs)), "--dir", str(proc.dir)]
        command += ["--switch", str(self.ports[0]), "--bucket", str(self.ports[1])]
        command += ["--seed", str(self.seed), "--boot", str(proc.boot)]
        command += ["--bug", self.bug] * bool(self.bug)
        with (self.root / f"n{proc.id}.err").open("ab") as errors:
            proc.process = subprocess.Popen(command, stderr=errors, stdout=subprocess.DEVNULL, cwd=HOME)

    def kill(self, proc: Proc) -> None:
        if not proc.process:
            return
        proc.process.kill()
        proc.process.wait()
        proc.process = None
        proc.writer = None
        proc.port = 0
        proc.frozen = False

    def thaw(self, proc: Proc) -> None:
        if proc.process and proc.frozen:
            proc.process.send_signal(signal.SIGCONT)
        proc.frozen = False

    async def supervise(self) -> None:
        while True:
            await asyncio.sleep(0.1)
            for proc in self.procs:
                if not proc.process or proc.process.poll() is None:
                    continue
                code = proc.process.returncode
                proc.process = None
                proc.writer = None
                proc.port = 0
                tail = (self.root / f"n{proc.id}.err").read_text(errors="replace")[-1500:]
                self.panics.append(f"n{proc.id} at {self.seconds():.3f}s exited with {code}\n{tail}")
                self.later(1.0, lambda proc=proc: self.start(proc))

    async def switched(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            hello = await framed(reader)
            proc = self.procs[hello[1]]
            proc.writer = writer
            proc.port = hello[2]
            while True:
                sent = await framed(reader)
                self.route(proc.id, sent[1], sent[2])
        except (asyncio.IncompleteReadError, ConnectionError):
            writer.close()

    def route(self, sender: int, to: int, message: tuple) -> None:
        self.stats["messages"] += 1
        if (sender, to) in self.blocked or self.rng.random() < self.loss:
            return
        copies = 2 if self.rng.random() < self.duplicate else 1
        for copy in range(copies):
            lag = self.rng.uniform(0.02, 0.3) if self.slow and self.rng.random() < 0.2 else 0.0
            self.later(lag, lambda: self.deliver(sender, to, message))

    def deliver(self, sender: int, to: int, message: tuple) -> None:
        writer = self.procs[to].writer
        if (sender, to) in self.blocked or not writer or writer.is_closing():
            return
        writer.write(frame(("deliver", sender, message)))

    def stored(self, kind: str, arguments: tuple) -> Found:
        self.stats[f"store {kind}"] += 1
        return getattr(self.bucket, kind)(*arguments)

    def respond(self, writer: asyncio.StreamWriter, reply: tuple) -> None:
        if not writer.is_closing():
            writer.write(frame(reply))

    async def bucketed(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            id = await framed(reader)
            while True:
                request, kind, arguments = await framed(reader)
                if id in self.storeless or self.rng.random() < self.store_loss:
                    if self.rng.random() < 0.5:
                        self.later(
                            self.rng.uniform(1.0, 3.0),
                            lambda kind=kind, arguments=arguments: self.stored(kind, arguments),
                        )
                    continue
                found = self.stored(kind, arguments)
                if self.rng.random() < self.store_loss:
                    continue
                self.later(self.rng.uniform(0.002, 0.02), lambda reply=(request, found): self.respond(writer, reply))
        except (asyncio.IncompleteReadError, ConnectionError):
            writer.close()

    async def listen(self, link: Link, reader: asyncio.StreamReader) -> None:
        try:
            while True:
                request, value = await framed(reader)
                answered = self.waiting.pop(request, None)
                if answered:
                    answered(value)
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.CancelledError):
            link.writer.close()

    async def link(self, client: int, node: int) -> Link:
        port = self.procs[node].port
        if not port:
            raise ConnectionRefusedError
        found = self.links.get((client, node))
        if found and found.port == port and not found.writer.is_closing():
            return found
        reader, writer = await asyncio.open_connection(HOST, port)
        link = Link(port, writer, None)
        link.task = asyncio.ensure_future(self.listen(link, reader))
        self.links[(client, node)] = link
        return link

    async def ask(self, client: int, node: int, payload: tuple, answered: Callable[[object], None]) -> None:
        request = next(self.sent)
        try:
            link = await self.link(client, node)
        except OSError:
            answered(Reply(False))
            return
        self.waiting[request] = answered
        link.writer.write(frame((payload[0], request, *payload[1:])))

    def routed(self, client: int, txn: Txn) -> int:
        nodes = len(self.procs)
        if self.design.sticky:
            return client % nodes
        if txn.read_only and self.rng.random() < 0.5:
            return self.rng.randrange(nodes)
        if self.hints.get(client) is None:
            self.hints[client] = self.rng.randrange(nodes)
        return self.hints[client]

    def step(self, client: int) -> None:
        if self.seconds() >= self.stop:
            return
        call = self.workload.call(self.rng, client, self.clients)
        op = Op(len(self.ops), self.processes[client], client, call, self.clock())
        self.ops.append(op)
        txn = Txn(op.index, self.workload.statements(call), client)
        self.later(self.timeout, lambda: self.expire(op))
        self.attempt(op, txn)

    def attempt(self, op: Op, txn: Txn) -> None:
        if op.status != "pending" or op.sent == self.attempts:
            return
        op.sent += 1
        node = self.routed(op.client, txn)
        retry = self.loop.call_later(self.rng.uniform(*self.patience), self.attempt, op, txn)
        asyncio.ensure_future(
            self.ask(op.client, node, ("submit", txn), lambda reply: self.answered(op, txn, retry, node, reply))
        )

    def answered(self, op: Op, txn: Txn, retry: asyncio.TimerHandle, node: int, reply: Reply) -> None:
        if op.status != "pending":
            return
        if reply.ok:
            op.node = node
            op.results = reply.results
            self.hints[op.client] = self.hints.get(op.client) if txn.read_only else node
            self.finish(op, "ok")
            return
        op.refused += 1
        self.hints[op.client] = reply.hint
        retry.cancel()
        if op.sent < self.attempts:
            self.later(self.rng.uniform(*self.backoff), lambda: self.attempt(op, txn))
            return
        if op.refused == op.sent:
            self.finish(op, "fail")

    def finish(self, op: Op, status: str) -> None:
        op.status = status
        op.completed = self.clock()
        self.stats["attempts"] += op.sent
        self.later(self.rng.uniform(*self.think), lambda: self.step(op.client))

    def expire(self, op: Op) -> None:
        if op.status != "pending":
            return
        self.processes[op.client] += self.clients
        self.hints[op.client] = None
        self.finish(op, "info")

    def partition(self) -> None:
        rng = self.rng
        self.blocked.clear()
        self.storeless.clear()
        if rng.random() < 0.3:
            self.note("partition healed")
            return
        nodes = list(range(len(self.procs)))
        rng.shuffle(nodes)
        cut = nodes[: rng.randint(1, max(1, len(nodes) // 2))]
        rest = [node for node in nodes if node not in cut]
        oneway = rng.random() < 0.2
        self.blocked.update((a, b) for a in cut for b in rest)
        if not oneway:
            self.blocked.update((b, a) for a in cut for b in rest)
            self.storeless.update(node for node in cut if rng.random() < 0.6)
        self.note(f"partition {sorted(cut)} | {sorted(rest)} oneway={oneway} storeless={sorted(self.storeless)}")

    def crash(self) -> None:
        alive = [proc for proc in self.procs if proc.process]
        if not alive:
            return
        proc = self.rng.choice(alive)
        self.kill(proc)
        self.stats["crashes"] += 1
        self.note(f"kill -9 n{proc.id}")
        self.later(self.rng.uniform(0.2, 3.0), lambda: self.start(proc))

    def wipe(self) -> None:
        proc = self.rng.choice([proc for proc in self.procs if proc.id not in self.design.spared])
        self.kill(proc)
        shutil.rmtree(proc.dir, ignore_errors=True)
        self.wipes.append((self.clock(), proc.id))
        self.note(f"wipe n{proc.id}")
        self.later(self.rng.uniform(0.2, 3.0), lambda: self.start(proc))

    def pause(self) -> None:
        alive = [proc for proc in self.procs if proc.process and not proc.frozen]
        if not alive:
            return
        proc = self.rng.choice(alive)
        length = self.rng.uniform(0.2, 6.0)
        proc.process.send_signal(signal.SIGSTOP)
        proc.frozen = True
        self.note(f"SIGSTOP n{proc.id} for {length:.3f}s")
        self.later(length, lambda: self.thaw(proc))

    def clock_jump(self) -> None:
        proc = self.rng.choice(self.procs)
        jump = self.rng.choice([self.rng.randint(MS, 500 * MS), self.rng.randint(SECOND, 300 * SECOND)])
        skew = self.rng.choice([0, jump, -jump])
        if proc.writer:
            proc.writer.write(frame(("skew", skew)))
        self.note(f"clock n{proc.id} skew {skew / SECOND:+.3f}s")

    def network(self) -> None:
        self.loss = self.rng.choice([0.0, 0.05, 0.2])
        self.duplicate = self.rng.choice([0.0, 0.1])
        self.slow = self.rng.random() < 0.5
        self.store_loss = self.rng.choice([0.0, 0.1])
        self.note(f"network loss={self.loss} duplicate={self.duplicate} slow={self.slow} store loss={self.store_loss}")

    def misbehave(self) -> None:
        self.bucket.stale = self.rng.choice([0.0, 0.3])
        self.bucket.echo = self.rng.choice([0.0, 0.2])
        self.bucket.rot = self.rng.choice([0.0, 0.1])
        self.note(f"bucket stale={self.bucket.stale} echo={self.bucket.echo} rot={self.bucket.rot}")

    def split(self) -> None:
        self.bucket.split = self.rng.choice([0.0, 0.5])
        self.note(f"bucket split={self.bucket.split}")

    def corrupt(self) -> None:
        proc = self.rng.choice(self.procs)
        if proc.writer:
            proc.writer.write(frame(("corrupt", self.rng.getrandbits(32))))
        self.note(f"corrupt n{proc.id}")

    def heal(self) -> None:
        self.blocked.clear()
        self.storeless.clear()
        self.loss = 0.0
        self.duplicate = 0.0
        self.slow = False
        self.store_loss = 0.0
        self.bucket.calm()
        for proc in self.procs:
            self.thaw(proc)
            self.start(proc)
        self.note("healed")

    async def nemesis(self) -> None:
        actions = {"clock": self.clock_jump, "bucket": self.misbehave}
        await asyncio.sleep(self.rng.uniform(0.5, 2.0))
        while self.faults and self.seconds() < self.calm:
            name = self.rng.choice(self.faults)
            actions.get(name, getattr(self, name, None))()
            await asyncio.sleep(self.rng.uniform(0.5, 3.0))
        await asyncio.sleep(max(0.0, self.calm - self.seconds()))
        self.heal()

    async def asked(self, proc: Proc) -> object:
        done: asyncio.Future = self.loop.create_future()
        await self.ask(-1, proc.id, ("snapshot",), lambda value: done.done() or done.set_result(value))
        try:
            return await asyncio.wait_for(done, 2.0)
        except TimeoutError:
            return None

    async def pictured(self, proc: Proc) -> dict[str, list]:
        deadline = self.seconds() + self.patient
        while self.seconds() < deadline:
            self.thaw(proc)
            self.start(proc)
            found = await self.asked(proc)
            if isinstance(found, dict):
                return found
            await asyncio.sleep(0.3)
        self.panics.append(f"n{proc.id} gave no final state within {self.patient:.0f}s")
        return {table: [] for table in TABLES} | {"integrity": []}

    async def run(self) -> Outcome:
        switch = await asyncio.start_server(self.switched, HOST, 0)
        bucket = await asyncio.start_server(self.bucketed, HOST, 0)
        self.ports = (switch.sockets[0].getsockname()[1], bucket.sockets[0].getsockname()[1])
        for proc in self.procs:
            self.start(proc)
        while not all(proc.port for proc in self.procs):
            await asyncio.sleep(0.02)
            if micros() - self.started > self.patient * SECOND:
                raise RuntimeError("the node processes did not start")
        self.started = micros()
        tasks = [asyncio.ensure_future(self.supervise()), asyncio.ensure_future(self.nemesis())]
        for client in range(self.clients):
            self.later(self.rng.uniform(0, 0.05), lambda client=client: self.step(client))
        await asyncio.sleep(self.end)
        snapshots = dict(
            zip(range(len(self.procs)), await asyncio.gather(*map(self.pictured, self.procs)), strict=True)
        )
        for task in tasks:
            task.cancel()
        for proc in self.procs:
            self.kill(proc)
        switch.close()
        bucket.close()
        self.stats.update(Counter(f"ops {op.status}" for op in self.ops))
        self.stats["objects"], self.stats["object bytes"] = self.bucket.held()
        return Outcome(self.ops, snapshots, self.panics, self.events, self.wipes, self.stats)


async def staged(case: Case, quiet: float) -> Verdict:
    design = DESIGNS[case.design]
    workload = WORKLOADS[case.workload]()
    faults = active(design, case.profile)
    root = Path(tempfile.mkdtemp(prefix="synclab-live-"))
    live = Live(design, workload, faults, case.seed, root, float(case.duration), quiet, case.bug)
    try:
        outcome = await live.run()
    finally:
        for proc in live.procs:
            live.kill(proc)
        shutil.rmtree(root, ignore_errors=True)
    return weigh(case, design, workload, faults, outcome)


def judge(case: Case, quiet: float = 10.0) -> Verdict:
    return asyncio.run(staged(case, quiet))


def main() -> int:
    if sys.argv[1:2] == ["node"]:
        return node_main(sys.argv[2:])
    parser = argparse.ArgumentParser(prog="synclab.live", description=__doc__)
    parser.add_argument("--design", choices=sorted(DESIGNS))
    parser.add_argument("--workload")
    parser.add_argument("--profile", default="mix")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--seeds", type=int, default=1)
    parser.add_argument("--duration", type=int, default=15, help="seconds of client load")
    parser.add_argument("--quiet", type=float, default=10.0, help="seconds to wait before the final read")
    parser.add_argument("--bug")
    parser.add_argument("--jobs", type=int, default=max(1, (os.cpu_count() or 2) // 3))
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    seeds = [args.seed] if args.seed is not None else list(range(args.seeds))
    todo = [
        Case(design.name, workload, args.profile, seed, args.bug, args.duration, live=True)
        for design in DESIGNS.values()
        if args.design in (None, design.name)
        for workload in design.claims
        if args.workload in (None, workload)
        for seed in seeds
    ]
    with ProcessPoolExecutor(min(args.jobs, len(todo))) as pool:
        verdicts = list(pool.map(judge, todo, [args.quiet] * len(todo), chunksize=1))
    if args.verbose:
        for verdict in verdicts:
            print(verdict.case.command)
            explain(verdict)
    return report(verdicts)


if __name__ == "__main__":
    sys.exit(main())
