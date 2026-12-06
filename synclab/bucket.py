"""An object store with conditional writes, and the ways a real bucket can misbehave."""

from __future__ import annotations

import pickle
import random
import zlib
from collections.abc import Callable
from dataclasses import dataclass

Entry = tuple[int, int, bytes | None]


@dataclass(frozen=True)
class Found:
    status: str
    value: object = None
    version: int = 0
    keys: tuple[str, ...] = ()


def seal(value: object) -> bytes:
    body = pickle.dumps(value, protocol=5)
    return body + zlib.crc32(body).to_bytes(4, "big")


def intact(blob: bytes) -> bool:
    return zlib.crc32(blob[:-4]) == int.from_bytes(blob[-4:], "big")


def opened(found: Found, verify: bool = True) -> Found:
    if not isinstance(found.value, bytes):
        return found
    if verify and not intact(found.value):
        return Found("timeout")
    return Found(found.status, pickle.loads(found.value[:-4]), found.version, found.keys)


def damaged(blob: bytes, rng: random.Random) -> bytes:
    position = rng.randrange(len(blob))
    return blob[:position] + bytes([blob[position] ^ (1 << rng.randrange(8))]) + blob[position + 1 :]


class Bucket:
    """Keys hold sealed bytes. `stale`, `echo`, `rot` and `split` are the chances of each misbehavior."""

    window = 2_000_000
    race = 200_000

    def __init__(self, rng: random.Random, now: Callable[[], int]) -> None:
        self.rng = rng
        self.now = now
        self.history: dict[str, list[Entry]] = {}
        self.versions = 0
        self.stale = 0.0
        self.echo = 0.0
        self.rot = 0.0
        self.split = 0.0

    def lag(self, chance: float, bound: int) -> int:
        if not chance or self.rng.random() >= chance:
            return 0
        return self.rng.randint(0, bound)

    def state(self, key: str, age: int = 0) -> tuple[int, bytes | None]:
        moment = self.now() - age
        found = next((entry for entry in reversed(self.history.get(key, [])) if entry[0] <= moment), None)
        if not found or not found[2]:
            return 0, None
        return found[1], found[2]

    def record(self, key: str, blob: bytes | None) -> int:
        self.versions += 1
        entries = self.history.setdefault(key, [])
        horizon = self.now() - self.window
        while len(entries) > 1 and entries[1][0] <= horizon:
            entries.pop(0)
        entries.append((self.now(), self.versions, blob))
        return self.versions

    def get(self, key: str) -> Found:
        version, blob = self.state(key, self.lag(self.stale, self.window))
        if not blob:
            return Found("missing")
        if self.rot and self.rng.random() < self.rot:
            return Found("ok", damaged(blob, self.rng), version)
        return Found("ok", blob, version)

    def write(self, key: str, blob: bytes, absent: bool, version: int | None) -> Found:
        seen, present = self.state(key, self.lag(self.split, self.race))
        if (absent and present) or (version is not None and version != seen):
            current, value = self.state(key)
            return Found("conflict", value, current)
        return Found("ok", version=self.record(key, blob))

    def put(self, key: str, blob: bytes, absent: bool = False, version: int | None = None) -> Found:
        found = self.write(key, blob, absent, version)
        if found.status == "ok" and self.echo and self.rng.random() < self.echo:
            return self.write(key, blob, absent, version)
        return found

    def delete(self, key: str) -> Found:
        if self.state(key)[1]:
            self.record(key, None)
        return Found("ok")

    def list(self, prefix: str) -> Found:
        age = self.lag(self.stale, self.window)
        keys = sorted(key for key in self.history if key.startswith(prefix) and self.state(key, age)[1])
        return Found("ok", keys=tuple(keys))

    def held(self) -> tuple[int, int]:
        blobs = [blob for blob in (self.state(key)[1] for key in self.history) if blob]
        return len(blobs), sum(len(blob) for blob in blobs)

    def calm(self) -> None:
        self.stale = 0.0
        self.echo = 0.0
        self.rot = 0.0
        self.split = 0.0
