"""Raft over statements with a checksum on every log entry; a damaged entry is fetched from a peer, never cut off."""

from __future__ import annotations

from synclab.designs import raft_statements
from synclab.sim import Bug, Design


class Node(raft_statements.Node):
    repair = True


DESIGN = Design(
    name="raft-repair",
    summary="Raft with checksummed log entries, scrubbing and repair from peers (TigerBeetle's storage fault model)",
    build=Node,
    claims=raft_statements.DESIGN.claims,
    faults=frozenset({"partition", "crash", "clock", "network", "corrupt", "pause"}),
    bugs={"truncate": Bug("a damaged entry is treated as the end of the log", "set", "corrupt", "panic-free")},
)
