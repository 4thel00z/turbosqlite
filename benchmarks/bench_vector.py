"""Vector search: table scan, preloaded scan and quantized scan, with and without threads."""

import array
import os
import random
import subprocess
import sys
import time
from collections.abc import Callable

import turbosqlite

ROWS = 100_000
DIMENSION = 384
K = 10
QUERIES = 20


def best(run: Callable[[], object], repeats: int = 5) -> float:
    times = []
    for _ in range(repeats):
        start = time.perf_counter()
        run()
        times.append(time.perf_counter() - start)
    return min(times)


def vectors(count: int, seed: int) -> list[bytes]:
    rng = random.Random(seed)
    return [array.array("f", (rng.gauss(0, 1) for _ in range(DIMENSION))).tobytes() for _ in range(count)]


def measure() -> None:
    db = turbosqlite.connect(":memory:")
    db.execute("create table v(id integer primary key, e blob)")
    db.many("insert into v values (?, ?)", list(enumerate(vectors(ROWS, 1), start=1)))
    db.execute(f"select vector_init('v', 'e', 'type=FLOAT32,dimension={DIMENSION},distance=L2')")
    queries = vectors(QUERIES, 2)
    full = db.prepare("select rowid from vector_full_scan('v', 'e', ?, ?)")
    quant = db.prepare("select rowid from vector_quantize_scan('v', 'e', ?, ?)")

    def scan(statement: turbosqlite.Statement) -> float:
        return best(lambda: [statement.all((q, K)) for q in queries]) / QUERIES * 1e3

    table = scan(full)
    db.execute("select vector_preload('v', 'e')")
    preloaded = scan(full)
    start = time.perf_counter()
    db.run("insert into v values (?, ?)", (ROWS + 1, queries[0]))
    full.all((queries[0], K))
    rebuild = (time.perf_counter() - start) * 1e3
    db.execute("select vector_quantize('v', 'e')")
    db.execute("select vector_quantize_preload('v', 'e')")
    quantized = scan(quant)
    print(f"{os.environ['TURBOSQLITE_VECTOR_THREADS']:>7} | {table:10.2f} | {preloaded:15.2f} | {rebuild:22.1f} | {quantized:15.2f}")


def main() -> None:
    if os.environ.get("TURBOSQLITE_VECTOR_THREADS"):
        measure()
        return
    print(f"{ROWS:,} vectors of {DIMENSION} float32, top {K}, ms per query, best of 5")
    print("threads | table scan | preloaded scan | first query after write | quantized scan", flush=True)
    for threads in ("1", "4", str(os.cpu_count())):
        env = {**os.environ, "TURBOSQLITE_VECTOR_THREADS": threads}
        subprocess.run([sys.executable, __file__], env=env, check=True)


if __name__ == "__main__":
    main()
