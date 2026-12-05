"""Last-writer-wins per column, ordered by a hybrid logical clock, synced through one hub node."""

from __future__ import annotations

from synclab.crdt import Replica
from synclab.sim import MS, Bug, Design

AP = frozenset({"panic-free", "converge", "integrity"})


class Node(Replica):
    flavor = "lww"

    def stamp(self) -> int:
        if self.env.bug == "wall-clock":
            return self.env.now()
        return max(super().stamp(), self.env.now())

    def partners(self) -> list[int]:
        if self.env.id:
            return [0]
        return self.env.peers


DESIGN = Design(
    name="lww-hlc",
    summary="last-writer-wins per column, hybrid logical clocks, every replica syncs with one hub (SQLite-Sync)",
    build=Node,
    claims={
        "set": AP | {"no-lost", "no-phantom", "bounded-loss"},
        "churn": AP | {"private-exact", "paired-exact", "valid"},
        "append": AP | {"no-garbage", "no-dup"},
    },
    faults=frozenset({"partition", "crash", "clock", "network", "wipe", "pause"}),
    waive={
        "wipe": frozenset({"no-lost", "no-dup", "private-exact", "paired-exact"}),
        "partition": frozenset({"bounded-loss"}),
        "crash": frozenset({"bounded-loss"}),
        "network": frozenset({"bounded-loss"}),
        "pause": frozenset({"bounded-loss"}),
    },
    nodes=5,
    sticky=True,
    spared=frozenset({0}),
    loss_window=600 * MS,
    bugs={"wall-clock": Bug("stamps come from the wall clock alone", "churn", "clock", "private-exact")},
)
