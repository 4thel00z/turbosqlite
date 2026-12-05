"""Raft leader election and log replication, with term, vote and log stored in SQLite."""

from __future__ import annotations

import random
import zlib
from collections.abc import Callable

from synclab.sim import MS, Env, Timer

Payload = str | bytes | None
Entry = tuple[int, int, Payload]


def checksum(index: int, term: int, payload: Payload) -> int:
    body = payload.encode() if isinstance(payload, str) else payload or b""
    return zlib.crc32(body, zlib.crc32(f"{index}:{term}".encode()))


class Raft:
    heartbeat = 50 * MS
    election = (150 * MS, 300 * MS)
    batch = 64
    scrub = 100 * MS

    def __init__(
        self,
        env: Env,
        apply: Callable[[int, int, Payload], None],
        applied: int,
        elected: Callable[[], None] | None = None,
        repair: bool = False,
    ) -> None:
        self.env = env
        self.apply = apply
        self.elected = elected
        self.repair = repair
        self.faulty: set[int] = set()
        self.scrubbed = 0
        self.db = env.db("raft")
        if not self.db.value("select count(*) from sqlite_master where name = 'log'"):
            self.db.execute(
                "begin;"
                "create table meta(term integer, voted integer);"
                "insert into meta values (0, null);"
                "create table log(idx integer primary key, term integer, payload, sum integer);"
                "commit;"
            )
        self.term, self.voted = self.db.one("select term, voted from meta")
        self.last = self.db.value("select coalesce(max(idx), 0) from log")
        self.role = "follower"
        self.leader: int | None = None
        self.commit = applied
        self.applied = applied
        self.votes: set[int] = set()
        self.next: dict[int, int] = {}
        self.match: dict[int, int] = {}
        self.timer = Timer()
        self.rearm()
        if repair:
            env.timer(self.scrub, self.inspect)

    def store(self, index: int, term: int, payload: Payload) -> None:
        self.db.run(
            "insert or replace into log values (?, ?, ?, ?)", (index, term, payload, checksum(index, term, payload))
        )

    def intact(self, first: int, limit: int) -> tuple[Entry, ...]:
        found = self.db.all(
            "select idx, term, payload, sum from log where idx >= ? order by idx limit ?", (first, limit)
        )
        good: list[Entry] = []
        for index, term, payload, stored in found:
            if self.repair and (index in self.faulty or checksum(index, term, payload) != stored):
                self.damaged(index)
                break
            good.append((index, term, payload))
        return tuple(good)

    def damaged(self, index: int) -> None:
        if self.env.bug == "truncate":
            self.db.run("delete from log where idx >= ?", (index,))
            self.last = index - 1
            self.commit = min(self.commit, self.last)
            self.applied = min(self.applied, self.last)
            return
        self.faulty.add(index)
        if self.role == "leader":
            self.follow(self.term)
        for peer in self.env.peers:
            self.env.send(peer, ("repair?", self.term, index, self.term_at(index)))

    def inspect(self) -> None:
        self.env.timer(self.scrub, self.inspect)
        for index in sorted(self.faulty):
            self.damaged(index)
        checked = self.intact(self.scrubbed + 1, self.batch)
        self.scrubbed = checked[-1][0] if checked else 0
        self.deliver()

    def corrupt(self, rng: random.Random) -> str:
        candidates = [index for (index,) in self.db.all("select idx from log where payload is not null order by idx")]
        if not candidates:
            return "nothing"
        index = rng.choice(candidates[-50:] if rng.random() < 0.7 else candidates)
        payload = self.db.value("select payload from log where idx = ?", (index,))
        position = rng.randrange(len(payload))
        swapped = "#" if payload[position] != "#" else "!"
        self.db.run(
            "update log set payload = ? where idx = ?", (payload[:position] + swapped + payload[position + 1 :], index)
        )
        return f"entry {index}"

    def term_at(self, index: int) -> int:
        if not index:
            return 0
        return self.db.value("select term from log where idx = ?", (index,))

    def save(self) -> None:
        self.db.run("update meta set term = ?, voted = ?", (self.term, self.voted))

    def rearm(self) -> None:
        self.timer.cancel()
        self.timer = self.env.timer(self.env.rng.randint(*self.election), self.campaign)

    def follow(self, term: int) -> None:
        if term > self.term:
            self.term = term
            self.voted = None
            self.save()
        if self.role == "leader":
            self.rearm()
        self.role = "follower"

    def campaign(self) -> None:
        if self.role == "leader":
            return
        if self.faulty:
            self.rearm()
            return
        self.term += 1
        self.voted = self.env.id
        self.save()
        self.role = "candidate"
        self.leader = None
        self.votes = {self.env.id}
        self.rearm()
        for peer in self.env.peers:
            self.env.send(peer, ("vote?", self.term, self.last, self.term_at(self.last)))
        self.tally()

    def tally(self) -> None:
        if self.role != "candidate" or len(self.votes) <= self.env.size // 2:
            return
        self.role = "leader"
        self.leader = self.env.id
        self.timer.cancel()
        self.next = {peer: self.last + 1 for peer in self.env.peers}
        self.match = {peer: 0 for peer in self.env.peers}
        self.propose(None)
        if self.elected:
            self.elected()
        self.beat()

    def beat(self) -> None:
        if self.role != "leader":
            return
        for peer in self.env.peers:
            self.replicate(peer)
        self.env.timer(self.heartbeat, self.beat)

    def propose(self, payload: Payload) -> int:
        if self.role != "leader":
            return 0
        self.last += 1
        self.store(self.last, self.term, payload)
        for peer in self.env.peers:
            self.replicate(peer)
        self.advance()
        return self.last

    def replicate(self, peer: int) -> None:
        first = self.next[peer]
        entries = self.intact(first, self.batch)
        if self.role != "leader":
            return
        self.env.send(peer, ("append", self.term, first - 1, self.term_at(first - 1), entries, self.commit))
        self.next[peer] = first + len(entries)

    def advance(self) -> None:
        reached = sorted([*self.match.values(), self.last], reverse=True)
        quorum = reached[0] if self.env.bug == "weak-quorum" else reached[self.env.size // 2]
        if quorum > self.commit and self.term_at(quorum) == self.term:
            self.commit = quorum
        self.deliver()

    def deliver(self) -> None:
        while self.applied < self.commit:
            found = self.intact(self.applied + 1, 1)
            if not found:
                return
            index, term, payload = found[0]
            self.applied = index
            self.apply(index, term, payload)

    def receive(self, sender: int, message: tuple) -> None:
        kind, term, *rest = message
        if term > self.term:
            self.follow(term)
        if kind == "vote?":
            self.vote(sender, term, *rest)
        if kind == "vote" and term == self.term and rest[0]:
            self.votes.add(sender)
            self.tally()
        if kind == "append":
            self.append(sender, term, *rest)
        if kind == "appended" and term == self.term and self.role == "leader":
            self.appended(sender, *rest)
        if kind == "repair?":
            index, entry_term = rest
            found = self.intact(index, 1) if self.term_at(index) == entry_term else ()
            if found:
                self.env.send(sender, ("repair", self.term, *found[0]))
        if kind == "repair" and rest[0] in self.faulty and self.term_at(rest[0]) == rest[1]:
            self.store(*rest)
            self.faulty.discard(rest[0])
            self.deliver()

    def vote(self, sender: int, term: int, last: int, last_term: int) -> None:
        fresh = (last_term, last) >= (self.term_at(self.last), self.last)
        granted = term == self.term and self.voted in (None, sender) and fresh
        if granted:
            self.voted = sender
            self.save()
            self.rearm()
        self.env.send(sender, ("vote", self.term, granted))

    def append(
        self, sender: int, term: int, previous: int, previous_term: int, entries: tuple[Entry, ...], commit: int
    ) -> None:
        if term < self.term:
            self.env.send(sender, ("appended", self.term, False, 0, self.last + 1))
            return
        self.follow(term)
        self.leader = sender
        self.rearm()
        if previous > self.last:
            self.env.send(sender, ("appended", self.term, False, 0, self.last + 1))
            return
        if self.term_at(previous) != previous_term:
            self.env.send(sender, ("appended", self.term, False, 0, previous))
            return
        for index, entry_term, payload in entries:
            if index <= self.last and self.term_at(index) == entry_term and index not in self.faulty:
                continue
            if index <= self.last and self.term_at(index) != entry_term:
                self.truncate(index)
            self.store(index, entry_term, payload)
            self.faulty.discard(index)
            self.last = max(self.last, index)
        matched = previous + len(entries)
        self.commit = max(self.commit, min(commit, matched))
        self.deliver()
        self.env.send(sender, ("appended", self.term, True, matched, 0))

    def truncate(self, index: int) -> None:
        if index <= self.commit:
            raise RuntimeError(f"n{self.env.id} asked to drop committed entry {index}, commit is {self.commit}")
        self.db.run("delete from log where idx >= ?", (index,))
        self.last = index - 1
        self.faulty = {damaged for damaged in self.faulty if damaged < index}

    def appended(self, sender: int, ok: bool, matched: int, hint: int) -> None:
        if not ok:
            self.next[sender] = max(1, min(hint, self.next[sender]))
            self.replicate(sender)
            return
        self.match[sender] = max(self.match[sender], matched)
        self.next[sender] = max(self.next[sender], matched + 1)
        self.advance()
