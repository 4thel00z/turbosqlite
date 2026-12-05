"""Read committed transactions out of a SQLite WAL file and write their pages into a database file."""

from __future__ import annotations

import os
import struct
from collections.abc import Callable
from pathlib import Path

HEADER = 32
FRAME = 24
PAGE = 4096

Commit = tuple[int, tuple[tuple[int, bytes], ...]]


def log_of(path: Path) -> Path:
    return path.with_name(path.name + "-wal")


def read(path: Path, offset: int) -> tuple[tuple[Commit, ...], int]:
    wal = log_of(path)
    if not wal.exists():
        return (), offset
    with wal.open("rb") as file:
        salts = file.read(HEADER)[16:24]
        file.seek(offset)
        data = file.read()
    commits: list[Commit] = []
    pages: dict[int, bytes] = {}
    position = 0
    consumed = 0
    while position + FRAME + PAGE <= len(data):
        number, size = struct.unpack_from(">II", data, position)
        if data[position + 8 : position + 16] != salts:
            break
        pages[number] = data[position + FRAME : position + FRAME + PAGE]
        position += FRAME + PAGE
        if size:
            commits.append((size, tuple(sorted(pages.items()))))
            pages = {}
            consumed = position
    return tuple(commits), offset + consumed


def apply(path: Path, commits: tuple[Commit, ...], step: Callable[[], None]) -> None:
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        for size, pages in commits:
            for number, content in pages:
                step()
                os.pwrite(descriptor, content, (number - 1) * PAGE)
            os.ftruncate(descriptor, size * PAGE)
    finally:
        os.close(descriptor)


def remove(path: Path) -> None:
    for found in (path, log_of(path), path.with_name(path.name + "-shm")):
        found.unlink(missing_ok=True)


def encode(commits: tuple[Commit, ...]) -> bytes:
    parts: list[bytes] = []
    for size, pages in commits:
        parts.append(struct.pack(">II", size, len(pages)))
        parts.extend(struct.pack(">I", number) + content for number, content in pages)
    return b"".join(parts)


def decode(data: bytes) -> tuple[Commit, ...]:
    commits: list[Commit] = []
    position = 0
    while position < len(data):
        size, total = struct.unpack_from(">II", data, position)
        starts = range(position + 8, position + 8 + total * (4 + PAGE), 4 + PAGE)
        pages = tuple(
            (struct.unpack_from(">I", data, start)[0], data[start + 4 : start + 4 + PAGE]) for start in starts
        )
        commits.append((size, pages))
        position = starts.stop
    return tuple(commits)
