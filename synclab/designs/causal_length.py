"""Causal-length CRDT: a counter per row decides delete against insert, a version per column decides the value."""

from __future__ import annotations

from synclab.crdt import Replica
from synclab.designs.lww_hlc import AP
from synclab.sim import MS, Bug, Design


class Node(Replica):
    flavor = "causal"


CLAIMS = {
    "set": AP | {"no-lost", "no-phantom", "bounded-loss"},
    "churn": AP | {"private-exact", "paired-exact", "valid"},
    "append": AP | {"no-garbage", "no-dup"},
}
WAIVE = {
    "wipe": frozenset({"no-lost", "no-dup", "private-exact", "paired-exact"}),
    "partition": frozenset({"bounded-loss"}),
    "crash": frozenset({"bounded-loss"}),
    "network": frozenset({"bounded-loss"}),
    "pause": frozenset({"bounded-loss"}),
}
DESIGN = Design(
    name="causal-length",
    summary="causal-length CRDT with a version per column, no wall clock, replicas pull from each other (cr-sqlite)",
    build=Node,
    claims=CLAIMS,
    faults=frozenset({"partition", "crash", "clock", "network", "wipe", "pause"}),
    waive=WAIVE,
    nodes=5,
    sticky=True,
    loss_window=1500 * MS,
    bugs={"no-tiebreak": Bug("equal versions keep the local value", "churn", "partition", "converge")},
)
