import sqlite3
import struct
from pathlib import Path

import turbosqlite

POINTS = [(i, (float(i), float(i + 1), float(i + 2))) for i in range(1, 101)]


def blob(point: tuple[float, ...]) -> bytes:
    return struct.pack(f"{len(point)}f", *point)


def vector_db() -> turbosqlite.Connection:
    db = turbosqlite.connect(":memory:")
    db.execute("create table v(id integer primary key, e blob)")
    db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in POINTS])
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
    return db


def test_every_connection_has_the_vector_functions() -> None:
    db = turbosqlite.connect(":memory:")
    assert db.value("select vector_version()")
    assert db.value("select vector_backend()")


def test_full_scan_returns_nearest_rows_in_order() -> None:
    db = vector_db()
    rows = db.all(
        "select rowid, distance from vector_full_scan('v', 'e', ?, 3)", (blob((10.0, 11.0, 12.0)),)
    )
    assert [rowid for rowid, _ in rows][0] == 10
    assert sorted(rowid for rowid, _ in rows) == [9, 10, 11]
    assert rows[0][1] == 0.0


def test_quantized_scan_finds_the_exact_match() -> None:
    db = vector_db()
    db.execute("select vector_quantize('v', 'e')")
    db.execute("select vector_quantize_preload('v', 'e')")
    rows = db.all("select rowid from vector_quantize_scan('v', 'e', ?, 1)", (blob((50.0, 51.0, 52.0)),))
    assert rows == [(50,)]


async def test_async_connection_has_the_vector_functions() -> None:
    async with turbosqlite.connect_async(":memory:") as db:
        await db.execute("create table v(id integer primary key, e blob)")
        await db.run("insert into v values (1, vector_as_f32('[1,2,3]'))")
        await db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3')")
        rows = await db.all("select rowid from vector_full_scan('v', 'e', vector_as_f32('[1,2,3]'), 1)")
        assert rows == [(1,)]


def random_points(count: int, dimension: int, seed: int) -> list[tuple[float, ...]]:
    state = seed
    points = []
    for _ in range(count):
        point = []
        for _ in range(dimension):
            state = (state * 6364136223846793005 + 1442695040888963407) % 2**64
            point.append((state >> 40) / 2**24 - 0.5)
        points.append(tuple(point))
    return points


def nearest(points: dict[int, tuple[float, ...]], query: tuple[float, ...], k: int) -> list[int]:
    def distance(rowid: int) -> float:
        return sum((a - b) ** 2 for a, b in zip(points[rowid], query))

    return sorted(points, key=distance)[:k]


def large_vector_db(path: str, points: dict[int, tuple[float, ...]]) -> turbosqlite.Connection:
    db = turbosqlite.connect(path, exclusive=False)
    db.execute("create table v(id integer primary key, e blob)")
    db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in points.items()])
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=256,distance=L2')")
    return db


def test_preloaded_scan_matches_the_table_scan_across_threads(tmp_path: Path) -> None:
    points = dict(enumerate(random_points(5000, 256, seed=7), start=1))
    db = large_vector_db(str(tmp_path / "v.db"), points)
    queries = random_points(4, 256, seed=11)
    scan = db.prepare("select rowid from vector_full_scan('v', 'e', ?, 10)")
    from_table = [[r for (r,) in scan.all((blob(q),))] for q in queries]
    assert db.value("select vector_preload('v', 'e')") == 5000
    assert [[r for (r,) in scan.all((blob(q),))] for q in queries] == from_table
    assert [sorted(rows) for rows in from_table] == [sorted(nearest(points, q, 10)) for q in queries]


def test_preloaded_copy_follows_every_write(tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    points = dict(enumerate(random_points(300, 256, seed=3), start=1))
    db = large_vector_db(path, points)
    db.execute("select vector_preload('v', 'e')")
    a, b, c, d = random_points(4, 256, seed=5)
    scan = db.prepare("select rowid from vector_full_scan('v', 'e', ?, 3)")

    def top(query: tuple[float, ...]) -> list[int]:
        return [r for (r,) in scan.all((blob(query),))]

    db.run("insert into v values (1000, ?)", (blob(a),))
    assert top(a)[0] == 1000
    db.run("update v set e = ? where id = 5", (blob(b),))
    assert top(b)[0] == 5
    db.run("delete from v where id = 1000")
    assert 1000 not in top(a)
    db.execute("begin")
    db.run("insert into v values (2000, ?)", (blob(c),))
    assert top(c)[0] == 2000
    db.execute("rollback")
    assert 2000 not in top(c)
    other = sqlite3.connect(path)
    other.execute("insert into v values (3000, ?)", (blob(d),))
    other.commit()
    other.close()
    assert top(d)[0] == 3000
    db.execute("select vector_preload_cleanup('v', 'e')")
    assert top(d)[0] == 3000


def test_quantized_scan_runs_on_threads() -> None:
    db = turbosqlite.connect(":memory:")
    points = dict(enumerate(random_points(5000, 256, seed=9), start=1))
    db.execute("create table v(id integer primary key, e blob)")
    db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in points.items()])
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=256,distance=L2')")
    db.execute("select vector_quantize('v', 'e', 'qtype=1BIT')")
    db.execute("select vector_quantize_preload('v', 'e')")
    rows = db.all("select rowid from vector_quantize_scan('v', 'e', ?, 5)", (blob(points[42]),))
    assert rows[0] == (42,)


def test_opening_a_database_adds_no_tables(tmp_path: Path) -> None:
    path = tmp_path / "plain.db"
    turbosqlite.connect(str(path)).close()
    check = sqlite3.connect(path)
    assert check.execute("select name from sqlite_master").fetchall() == []
    check.close()


def test_quantization_settings_survive_reopening(tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    with turbosqlite.connect(path) as db:
        db.execute("create table v(id integer primary key, e blob)")
        db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in POINTS])
        db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
        db.execute("select vector_quantize('v', 'e')")
    with turbosqlite.connect(path) as db:
        db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
        rows = db.all("select rowid from vector_quantize_scan('v', 'e', ?, 1)", (blob((7.0, 8.0, 9.0)),))
        assert rows == [(7,)]


def half(point: tuple[float, ...]) -> bytes:
    return struct.pack(f"<{len(point)}e", *point)


def half_values(point: tuple[float, ...]) -> tuple[float, ...]:
    return struct.unpack(f"<{len(point)}e", half(point))


def expected_distance(metric: str, a: tuple[float, ...], b: tuple[float, ...]) -> float:
    squared = sum((x - y) ** 2 for x, y in zip(a, b))
    dot = sum(x * y for x, y in zip(a, b))
    norms = sum(x * x for x in a) ** 0.5 * sum(y * y for y in b) ** 0.5
    return {
        "L2": squared**0.5,
        "SQUARED_L2": squared,
        "L1": sum(abs(x - y) for x, y in zip(a, b)),
        "DOT": -dot,
        "COSINE": 1 - dot / norms,
    }[metric]


def test_float16_distances_match_exact_arithmetic() -> None:
    dimension = 1027
    points = dict(enumerate((half_values(p) for p in random_points(200, dimension, seed=5)), start=1))
    query = half_values(random_points(1, dimension, seed=9)[0])
    for metric in ("L2", "SQUARED_L2", "L1", "DOT", "COSINE"):
        db = turbosqlite.connect(":memory:")
        db.execute("create table v(id integer primary key, e blob)")
        db.many("insert into v values (?, ?)", [(i, half(p)) for i, p in points.items()])
        db.execute(f"select vector_init('v', 'e', 'type=FLOAT16,dimension={dimension},distance={metric}')")
        db.execute("select vector_preload('v', 'e')")
        rows = db.all("select rowid, distance from vector_full_scan('v', 'e', ?, 5)", (half(query),))
        expected = sorted(points, key=lambda rowid: expected_distance(metric, points[rowid], query))[:5]
        assert [rowid for rowid, _ in rows] == expected, metric
        for rowid, distance in rows:
            want = expected_distance(metric, points[rowid], query)
            assert abs(distance - want) <= 1e-4 * max(1.0, abs(want)), (metric, distance, want)


def test_float16_rows_with_infinity_or_nan_keep_their_distances() -> None:
    dimension = 16
    points = {i: tuple([float(i)] * dimension) for i in range(1, 21)}
    db = turbosqlite.connect(":memory:")
    db.execute("create table v(id integer primary key, e blob)")
    db.many("insert into v values (?, ?)", [(i, half(p)) for i, p in points.items()])
    db.run("insert into v values (?, ?)", (100, half(tuple([float("inf")] + [5.0] * (dimension - 1)))))
    db.run("insert into v values (?, ?)", (101, half(tuple([float("nan")] + [5.0] * (dimension - 1)))))
    db.execute(f"select vector_init('v', 'e', 'type=FLOAT16,dimension={dimension},distance=L2')")
    db.execute("select vector_preload('v', 'e')")
    rows = db.all("select rowid, distance from vector_full_scan('v', 'e', ?, 3)", (half(tuple([5.0] * dimension)),))
    assert rows[0] == (5, 0.0)
    assert (101, 0.0) in rows
    assert 100 not in [rowid for rowid, _ in rows]
