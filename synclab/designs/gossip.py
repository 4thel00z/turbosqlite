"""Gossip mesh: changes spread by lossy broadcast, and range hashes find and repair what the broadcast missed."""

from __future__ import annotations

from collections.abc import Callable

from synclab.crdt import Change, Replica, bucketed, changes, digest, merge, version
from synclab.designs.causal_length import CLAIMS, WAIVE
from synclab.sim import MS, Bug, Design, Reply, Txn


class Node(Replica):
    flavor = "causal"
    interval = 500 * MS
    fanout = 2
    hops = 3
    buckets = 16

    def tick(self) -> None:
        if self.env.bug != "no-repair":
            self.env.send(self.env.rng.choice(self.env.peers), ("digest", digest(self.db, self.buckets)))
        self.env.timer(self.interval, self.tick)

    def spread(self, found: tuple[Change, ...], hops: int) -> None:
        if not found or not hops:
            return
        for peer in self.env.rng.sample(self.env.peers, min(self.fanout, len(self.env.peers))):
            self.env.send(peer, ("gossip", hops, found))

    def submit(self, txn: Txn, reply: Callable[[Reply], None]) -> None:
        before = version(self.db)
        super().submit(txn, reply)
        self.spread(changes(self.db, before, version(self.db)), self.hops)

    def receive(self, sender: int, message: tuple) -> None:
        kind, *rest = message
        if kind == "gossip":
            hops, found = rest
            before = version(self.db)
            merge(self.db, self.flavor, found)
            self.spread(changes(self.db, before, version(self.db)), hops - 1)
        if kind == "digest":
            mine = digest(self.db, self.buckets)
            differing = tuple(bucket for bucket in range(self.buckets) if mine[bucket] != rest[0][bucket])
            if differing:
                self.env.send(sender, ("repair", differing, bucketed(self.db, self.buckets, differing), True))
        if kind == "repair":
            differing, found, answer = rest
            merge(self.db, self.flavor, found)
            if answer:
                self.env.send(sender, ("repair", differing, bucketed(self.db, self.buckets, differing), False))


DESIGN = Design(
    name="gossip",
    summary="causal-length CRDT spread by gossip, repaired by comparing range hashes (Corrosion, Marmot)",
    build=Node,
    claims=CLAIMS,
    faults=frozenset({"partition", "crash", "clock", "network", "wipe", "pause"}),
    waive=WAIVE,
    nodes=5,
    sticky=True,
    loss_window=1500 * MS,
    bugs={"no-repair": Bug("no anti-entropy, broadcast only", "set", "network", "converge")},
)
