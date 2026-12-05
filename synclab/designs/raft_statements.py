"""Raft over SQL statements: the leader replicates each transaction's statements and every node runs them at commit."""

from __future__ import annotations

import json
import random
from collections.abc import Callable

from synclab.raft import Payload, Raft
from synclab.sim import Bug, Design, Env, Reply, Txn
from synclab.tables import create, dump, execute


class Node:
    repair = False

    def __init__(self, env: Env) -> None:
        self.env = env
        self.db = env.db("state")
        if create(self.db):
            self.db.execute("create table applied(idx integer); insert into applied values (0);")
        self.waiting: dict[int, tuple[int, Callable[[Reply], None]]] = {}
        self.raft = Raft(env, self.apply, self.db.value("select idx from applied"), repair=self.repair)

    def corrupt(self, rng: random.Random) -> str:
        return self.raft.corrupt(rng)

    def receive(self, sender: int, message: tuple) -> None:
        self.raft.receive(sender, message)

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        if self.env.bug == "local-read" and txn.read_only and self.raft.role == "leader":
            reply(Reply(True, execute(self.db, txn.statements)))
            return
        index = self.raft.propose(json.dumps(txn.statements))
        if not index:
            reply(Reply(False, hint=self.raft.leader))
            return
        self.waiting[index] = (self.raft.term, reply)

    def apply(self, index: int, term: int, payload: Payload) -> None:
        statements = tuple((sql, tuple(params)) for sql, params in json.loads(payload)) if payload else ()
        self.db.execute("begin")
        results = execute(self.db, statements)
        self.db.run("update applied set idx = ?", (index,))
        self.db.execute("commit")
        proposed, reply = self.waiting.pop(index, (0, None))
        if reply and proposed == term:
            reply(Reply(True, results))

    def snapshot(self) -> dict[str, list]:
        return dump(self.db)


DESIGN = Design(
    name="raft-statements",
    summary="Raft over SQL statements; a commit is acknowledged after a majority stored it (rqlite)",
    build=Node,
    claims={
        "set": frozenset({"panic-free", "converge", "integrity", "no-lost", "no-phantom"}),
        "append": frozenset(
            {
                "panic-free",
                "converge",
                "integrity",
                "no-lost",
                "no-dup",
                "no-garbage",
                "strict-serializable",
                "session-order",
            }
        ),
        "churn": frozenset({"panic-free", "converge", "integrity", "private-exact", "paired-exact", "valid"}),
    },
    faults=frozenset({"partition", "crash", "clock", "network"}),
    bugs={
        "weak-quorum": Bug("the leader commits without a majority", "set", "partition", "panic-free"),
        "local-read": Bug("the leader answers reads from its own state", "append", "partition", "strict-serializable"),
    },
)
