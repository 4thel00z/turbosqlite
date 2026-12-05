"""Raft over pages: the leader runs each transaction on a working copy and replicates the pages it changed."""

from __future__ import annotations

import shutil
from collections.abc import Callable

import turbosqlite

from synclab import wal
from synclab.designs.raft_statements import DESIGN as RAFT
from synclab.raft import Payload, Raft
from synclab.sim import Bug, Design, Disk, Env, Reply, Txn
from synclab.tables import TABLES, create, dump, execute, transact


class Node:
    def __init__(self, env: Env) -> None:
        self.env = env
        self.meta = env.db("meta")
        if not self.meta.value("select count(*) from sqlite_master"):
            self.meta.execute("create table me(applied integer); insert into me values (0);")
        self.path = env.path("state")
        self.work = env.path("work")
        self.db: Disk | None = None
        self.discard()
        self.barrier = 0
        self.offset = wal.HEADER
        self.waiting: dict[int, tuple[int, Callable[[Reply], None], tuple]] = {}
        self.raft = Raft(env, self.apply, self.meta.value("select applied from me"), elected=self.elected)

    def receive(self, sender: int, message: tuple) -> None:
        self.raft.receive(sender, message)

    def discard(self) -> None:
        self.env.close("work")
        wal.remove(self.work)
        self.db = None

    def elected(self) -> None:
        self.discard()
        self.barrier = self.raft.last

    def open(self) -> None:
        if self.path.exists():
            shutil.copyfile(self.path, self.work)
        self.db = self.env.db("work", file=True)
        create(self.db)
        commits, self.offset = wal.read(self.work, wal.HEADER)
        if commits:
            self.raft.propose(wal.encode(commits))

    def apply(self, index: int, term: int, payload: Payload) -> None:
        if payload:
            wal.apply(self.path, wal.decode(payload), self.env.step)
        self.meta.run("update me set applied = ?", (index,))
        proposed, reply, results = self.waiting.pop(index, (0, None, ()))
        if reply and proposed == term:
            reply(Reply(True, results))
        if self.raft.role == "leader" and index == self.barrier and term == self.raft.term:
            self.open()

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        if self.raft.role != "leader" or not self.db:
            reply(Reply(False, hint=self.raft.leader))
            return
        results = (execute if txn.read_only else transact)(self.db, txn.statements)
        if self.env.bug == "dirty-read" and txn.read_only:
            reply(Reply(True, results))
            return
        commits, self.offset = wal.read(self.work, self.offset)
        index = self.raft.propose(wal.encode(commits) if commits else None)
        self.waiting[index] = (self.raft.term, reply, results)

    def snapshot(self) -> dict[str, list]:
        if not self.path.exists():
            return {table: [] for table in TABLES} | {"integrity": [("ok",)]}
        db = turbosqlite.connect(str(self.path))
        try:
            return dump(db)
        finally:
            db.close()


DESIGN = Design(
    name="raft-pages",
    summary="Raft over WAL pages; the leader runs ahead on a working copy and acknowledges at majority commit (dqlite)",
    build=Node,
    claims=RAFT.claims,
    faults=frozenset({"partition", "crash", "clock", "network"}),
    bugs={
        "dirty-read": Bug(
            "reads are answered before their log entry commits", "append", "partition", "strict-serializable"
        )
    },
)
