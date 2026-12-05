"""Client workloads and the checks that judge a finished run: set, list-append and churn."""

from __future__ import annotations

import random

from synclab import elle
from synclab.sim import Design, Op, Outcome, Statement
from synclab.tables import PAIRED, TABLES

UNSURE = ("info", "pending")
WRITES = {
    "put": "insert into docs(id, title, body) values (?1, ?2, ?2) "
    "on conflict(id) do update set title = excluded.title, body = excluded.body",
    "title": "update docs set title = ?2 where id = ?1",
    "body": "update docs set body = ?2 where id = ?1",
    "del": "delete from docs where id = ?1",
}


def common(outcome: Outcome) -> dict[str, list[str]]:
    problems: dict[str, list[str]] = {"panic-free": list(outcome.panics), "converge": [], "integrity": []}
    nodes = sorted(outcome.snapshots)
    for node in nodes:
        if outcome.snapshots[node].get("integrity") != [("ok",)]:
            problems["integrity"].append(f"n{node}: {outcome.snapshots[node].get('integrity')}")
    for table in TABLES:
        states = {node: outcome.snapshots[node][table] for node in nodes}
        first = states[nodes[0]] if nodes else []
        for node in nodes[1:]:
            if states[node] == first:
                continue
            differing = sorted(set(first) ^ set(states[node]), key=repr)[:4]
            problems["converge"].append(f"{table}: n{nodes[0]} and n{node} differ, for example {differing}")
    return problems


class SetWorkload:
    name = "set"

    def __init__(self) -> None:
        self.added = 0

    def call(self, rng: random.Random, client: int, clients: int) -> tuple:
        self.added += 1
        return ("add", self.added)

    def statements(self, call: tuple) -> tuple[Statement, ...]:
        return (("insert into items(id, v) values (?, ?)", (call[1], f"v{call[1]}")),)

    def check(self, outcome: Outcome, design: Design) -> dict[str, list[str]]:
        problems = common(outcome) | {"no-lost": [], "no-phantom": [], "bounded-loss": []}
        attempted = {op.call[1] for op in outcome.ops}
        acked = {op.call[1]: op for op in outcome.ops if op.status == "ok"}
        lost: set[int] = set()
        for node, snapshot in sorted(outcome.snapshots.items()):
            present = {row[0] for row in snapshot["items"]}
            missing = sorted(set(acked) - present)
            lost.update(missing)
            if missing:
                problems["no-lost"].append(f"n{node} lost {len(missing)} acknowledged inserts, first {missing[:5]}")
            if present - attempted:
                problems["no-phantom"].append(f"n{node} holds rows nobody inserted: {sorted(present - attempted)[:5]}")
        outcome.stats["lost acknowledged"] = len(lost)
        for id in sorted(lost):
            op = acked[id]
            covered = any(
                node == op.node and time - design.loss_window <= op.completed <= time for time, node in outcome.wipes
            )
            if not covered:
                problems["bounded-loss"].append(f"insert {id} acknowledged by n{op.node} was lost outside the window")
        return problems


class AppendWorkload:
    name = "append"
    retire = 32

    def __init__(self) -> None:
        self.element = 0
        self.first = 0
        self.appended: dict[int, int] = {}

    def micro(self, rng: random.Random) -> tuple:
        key = self.first + rng.randrange(3)
        if rng.random() < 0.5:
            return ("r", key)
        self.element += 1
        self.appended[key] = self.appended.get(key, 0) + 1
        return ("append", key, self.element)

    def call(self, rng: random.Random, client: int, clients: int) -> tuple:
        micros = tuple(self.micro(rng) for position in range(rng.randint(1, 3)))
        if self.appended.get(self.first, 0) >= self.retire:
            self.first += 1
        return micros

    def statements(self, call: tuple) -> tuple[Statement, ...]:
        upsert = "insert into lists(k, v) values (?, ?) on conflict(k) do update set v = v || ',' || excluded.v"
        return tuple(
            ("select v from lists where k = ?", (micro[1],)) if micro[0] == "r" else (upsert, (micro[1], str(micro[2])))
            for micro in call
        )

    def check(self, outcome: Outcome, design: Design) -> dict[str, list[str]]:
        finals = {
            node: {key: elle.elements(text) for key, text in snapshot["lists"]}
            for node, snapshot in outcome.snapshots.items()
        }
        return common(outcome) | elle.analyze(outcome.ops, finals)


class ChurnWorkload:
    name = "churn"
    shared = range(100, 104)

    def __init__(self) -> None:
        self.tokens = 0

    def call(self, rng: random.Random, client: int, clients: int) -> tuple:
        self.tokens += 1
        token = f"t{self.tokens}"
        roll = rng.random()
        paired = [("title", id) for id in PAIRED if id % clients == client]
        paired += [("body", id) for id in PAIRED if (id + 1) % clients == client]
        if roll < 0.3 and paired:
            kind, id = rng.choice(paired)
            return (kind, id, token)
        id = rng.choice(self.shared) if roll > 0.8 else 1000 * (client + 1) + rng.randrange(6)
        return (rng.choice(["put", "put", "title", "body", "del"]), id, token)

    def statements(self, call: tuple) -> tuple[Statement, ...]:
        kind, id, token = call
        return ((WRITES[kind], (id,) if kind == "del" else (id, token)),)

    def expected(self, ops: list[Op]) -> tuple[str | None, str | None] | None:
        row: tuple[str | None, str | None] | None = None
        for op in ops:
            kind, token = op.call[0], op.call[2]
            if op.status != "ok":
                continue
            if kind == "put":
                row = (token, token)
            if kind == "del":
                row = None
            if kind == "title" and row:
                row = (token, row[1])
            if kind == "body" and row:
                row = (row[0], token)
        return row

    def check(self, outcome: Outcome, design: Design) -> dict[str, list[str]]:
        problems = common(outcome) | {"private-exact": [], "paired-exact": [], "valid": []}
        by_id: dict[int, list[Op]] = {}
        for op in outcome.ops:
            by_id.setdefault(op.call[1], []).append(op)
        for node, snapshot in sorted(outcome.snapshots.items()):
            rows = {row[0]: (row[1], row[2]) for row in snapshot["docs"]}
            for id, ops in sorted(by_id.items()):
                if id < 1000 or any(op.status in UNSURE for op in ops):
                    continue
                want = self.expected(ops)
                if rows.get(id) != want:
                    problems["private-exact"].append(f"n{node} doc {id}: have {rows.get(id)}, expected {want}")
            for id in PAIRED:
                for column, kind in enumerate(("title", "body")):
                    ops = [op for op in by_id.get(id, []) if op.call[0] == kind]
                    done = [op.call[2] for op in ops if op.status == "ok"]
                    allowed = {done[-1] if done else None} | {op.call[2] for op in ops if op.status in UNSURE}
                    have = rows[id][column] if id in rows else "(no row)"
                    if have not in allowed:
                        problems["paired-exact"].append(
                            f"n{node} doc {id}.{kind}: have {have}, allowed {sorted(allowed, key=repr)}"
                        )
            for id, row in sorted(rows.items()):
                written = by_id.get(id, [])
                if id not in PAIRED and not any(op.call[0] == "put" and op.status != "fail" for op in written):
                    problems["valid"].append(f"n{node} doc {id} exists but nobody put it")
                for column, kind in enumerate(("title", "body")):
                    tokens = {op.call[2] for op in written if op.call[0] in ("put", kind) and op.status != "fail"}
                    if row[column] and row[column] not in tokens:
                        problems["valid"].append(f"n{node} doc {id}.{kind} = {row[column]}, which nobody wrote")
        return problems


WORKLOADS: dict[str, type[SetWorkload | AppendWorkload | ChurnWorkload]] = {
    "set": SetWorkload,
    "append": AppendWorkload,
    "churn": ChurnWorkload,
}
