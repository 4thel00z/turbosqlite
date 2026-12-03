import random
import sqlite3
import struct
from pathlib import Path

import pytest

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


def nearest_rowids(db: turbosqlite.Connection, query: tuple[float, ...], k: int) -> list[int]:
    return [r for (r,) in db.all(f"select rowid from vector_full_scan('v', 'e', ?, {k})", (blob(query),))]


def test_delete_prepared_before_preload_empties_the_copy() -> None:
    db = vector_db()
    wipe = db.prepare("delete from v")
    wipe.run()
    db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in POINTS])
    db.execute("select vector_preload('v', 'e')")
    wipe.run()
    assert nearest_rowids(db, (10.0, 11.0, 12.0), 3) == []


def test_delete_prepared_while_another_table_has_a_copy_empties_the_copy() -> None:
    db = vector_db()
    db.execute("create table w(e blob)")
    db.many("insert into w values (?)", [(blob(p),) for _, p in POINTS])
    db.execute("select vector_init('w', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
    db.execute("select vector_preload('w', 'e')")
    wipe = db.prepare("delete from v")
    wipe.run()
    db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in POINTS])
    db.execute("select vector_preload('v', 'e')")
    wipe.run()
    assert nearest_rowids(db, (10.0, 11.0, 12.0), 3) == []
    db.prepare("delete from w").run()
    assert db.all("select rowid from vector_full_scan('w', 'e', ?, 3)", (blob((10.0, 11.0, 12.0)),)) == []


def test_upsert_through_a_unique_index_drops_the_replaced_row() -> None:
    db = turbosqlite.connect(":memory:")
    db.execute("create table v(id integer primary key, doc text unique, e blob)")
    db.many("insert into v values (?, ?, ?)", [(i, f"d{i}", blob(p)) for i, p in POINTS])
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
    db.execute("select vector_preload('v', 'e')")
    db.run("insert or replace into v values (500, 'd10', ?)", (blob((10.0, 11.0, 12.0)),))
    found = nearest_rowids(db, (10.0, 11.0, 12.0), 3)
    assert found[0] == 500
    assert 10 not in found


def test_preload_inside_a_rolled_back_transaction_forgets_its_rows() -> None:
    db = vector_db()
    db.execute("begin")
    db.run("insert into v values (2000, ?)", (blob((10.0, 11.0, 12.0)),))
    db.execute("select vector_preload('v', 'e')")
    db.execute("rollback")
    assert 2000 not in nearest_rowids(db, (10.0, 11.0, 12.0), 3)


async def test_async_writes_reach_the_preloaded_copy() -> None:
    async with turbosqlite.connect_async(":memory:") as db:
        await db.execute("create table v(id integer primary key, e blob)")
        await db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in POINTS])
        await db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
        await db.execute("select vector_preload('v', 'e')")
        scan = "select rowid from vector_full_scan('v', 'e', ?, 1)"
        query = (blob((0.5, 0.5, 0.5)),)
        await db.run("insert into v values (500, ?)", query)
        assert await db.all(scan, query) == [(500,)]
        await db.run("delete from v where id = 500")
        assert await db.all(scan, query) == [(1,)]


def test_vacuum_renumbering_rowids_rebuilds_the_copy(tmp_path: Path) -> None:
    db = turbosqlite.connect(str(tmp_path / "v.db"))
    db.execute("create table v(e blob)")
    db.many("insert into v values (?)", [(blob(p),) for _, p in POINTS])
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
    db.run("delete from v where rowid <= 50")
    db.execute("select vector_preload('v', 'e')")
    db.execute("vacuum")
    expected = db.value("select rowid from v where e = ?", (blob((60.0, 61.0, 62.0)),))
    assert nearest_rowids(db, (60.0, 61.0, 62.0), 1) == [expected]


def random_write(db: turbosqlite.Connection, pick: random.Random, next_rowid: int) -> int:
    rows = db.all("select rowid, doc from v")
    point = random_points(1, 8, seed=pick.randrange(2**32))[0]
    if not rows:
        db.run("insert into v(rowid, doc, e) values (?, ?, ?)", (next_rowid, f"d{next_rowid}", blob(point)))
        return next_rowid + 1
    rowid, doc = pick.choice(rows)
    choice = pick.randrange(6)
    if choice == 0:
        db.run("insert into v(rowid, doc, e) values (?, ?, ?)", (next_rowid, f"d{next_rowid}", blob(point)))
    if choice == 1:
        db.run("update v set e = ? where rowid = ?", (blob(point), rowid))
    if choice == 2:
        db.run("update v set rowid = ? where rowid = ?", (next_rowid, rowid))
    if choice == 3:
        db.run("delete from v where rowid = ?", (rowid,))
    if choice == 4:
        db.run("insert or replace into v(rowid, doc, e) values (?, ?, ?)", (next_rowid, doc, blob(point)))
    if choice == 5:
        db.run("update v set e = null where rowid = ?", (rowid,))
    return next_rowid + 1


def compare_through_random_writes(path: Path, schema: str, seed: int) -> None:
    db = turbosqlite.connect(str(path), exclusive=False)
    db.execute(f"create table v({schema})")
    start = random_points(200, 8, seed=seed)
    db.many("insert into v(rowid, doc, e) values (?, ?, ?)", [(i, f"d{i}", blob(p)) for i, p in enumerate(start, 1)])
    plain = turbosqlite.connect(str(path), exclusive=False)
    for connection in (db, plain):
        connection.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=8,distance=L2')")
    wipe = db.prepare("delete from v")
    db.execute("select vector_preload('v', 'e')")
    pick = random.Random(seed)
    queries = random_points(3, 8, seed=seed + 1)
    next_rowid = 1000
    for step in range(300):
        action = pick.randrange(10)
        if action < 5:
            next_rowid = random_write(db, pick, next_rowid)
        if action == 5:
            db.execute("begin")
            for _ in range(3):
                next_rowid = random_write(db, pick, next_rowid)
            nearest_rowids(db, queries[0], 8)
            db.execute(pick.choice(["rollback", "commit"]))
        if action == 6:
            more = random_points(40, 8, seed=step)
            db.many("insert into v(rowid, doc, e) values (?, ?, ?)", [(next_rowid + i, f"d{next_rowid + i}", blob(p)) for i, p in enumerate(more)])
            next_rowid += len(more)
        if action == 7:
            point = random_points(1, 8, seed=pick.randrange(2**32))[0]
            plain.run("insert into v(rowid, doc, e) values (?, ?, ?)", (next_rowid, f"d{next_rowid}", blob(point)))
            next_rowid += 1
        if action == 8:
            db.run("delete from v where rowid % 5 = ?", (pick.randrange(5),))
            db.execute("vacuum")
        if action == 9 and pick.randrange(4) == 0:
            wipe.run()
        assert [nearest_rowids(db, q, 8) for q in queries] == [nearest_rowids(plain, q, 8) for q in queries], step


def test_preloaded_copy_matches_the_table_through_random_writes(tmp_path: Path) -> None:
    compare_through_random_writes(tmp_path / "pk.db", "id integer primary key, doc text unique, e blob", seed=21)
    compare_through_random_writes(tmp_path / "rowid.db", "doc text unique, e blob", seed=22)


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


QUANT_TYPES = ["UINT8", "INT8", "BIT", "TURBO"]


TIED_QUANT_TYPES = {"BIT"}


def quantized_db(qtype: str, preload: bool, path: str = ":memory:") -> turbosqlite.Connection:
    db = turbosqlite.connect(path, exclusive=False)
    db.execute("create table if not exists v(id integer primary key, e blob)")
    db.many("insert or ignore into v values (?, ?)", [(i, blob(p)) for i, p in POINTS])
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
    db.execute(f"select vector_quantize('v', 'e', 'qtype={qtype}')")
    if preload:
        db.execute("select vector_quantize_preload('v', 'e')")
    return db


def quantized_top(db: turbosqlite.Connection, k: int) -> list[int]:
    query = blob((50.0, 51.0, 52.0))
    return [rowid for (rowid,) in db.all("select rowid from vector_quantize_scan('v', 'e', ?, ?)", (query, k))]


def existing(db: turbosqlite.Connection) -> set[int]:
    return {rowid for (rowid,) in db.all("select id from v where e is not null")}


@pytest.mark.parametrize("preload", [False, True])
@pytest.mark.parametrize("qtype", QUANT_TYPES)
def test_quantized_scan_skips_rows_deleted_after_the_snapshot(qtype: str, preload: bool) -> None:
    db = quantized_db(qtype, preload)
    before = quantized_top(db, 5)
    db.execute(f"delete from v where id in ({', '.join(str(rowid) for rowid in before[:3])})")
    after = quantized_top(db, 5)
    assert len(after) == 5
    assert set(after) <= existing(db)
    if qtype in TIED_QUANT_TYPES:
        return
    assert after[:2] == before[3:]


@pytest.mark.parametrize("preload", [False, True])
@pytest.mark.parametrize("qtype", QUANT_TYPES)
def test_quantized_scan_scans_again_when_most_candidates_are_gone(qtype: str, preload: bool) -> None:
    db = quantized_db(qtype, preload)
    db.execute("delete from v where id between 20 and 80")
    after = quantized_top(db, 10)
    assert len(after) == 10
    assert set(after) <= existing(db)


@pytest.mark.parametrize("qtype", QUANT_TYPES)
def test_quantized_scan_returns_fewer_rows_when_the_table_has_fewer(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.execute("delete from v where id > 4")
    assert sorted(quantized_top(db, 10)) == [1, 2, 3, 4]


@pytest.mark.parametrize("qtype", QUANT_TYPES)
def test_quantized_scan_skips_rows_whose_vector_became_null(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.execute("update v set e = null where id between 45 and 55")
    after = quantized_top(db, 5)
    assert len(after) == 5
    assert not set(after) & set(range(45, 56))


def test_quantized_scan_skips_rows_another_connection_deleted(tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = quantized_db("INT8", preload=True, path=path)
    other = turbosqlite.connect(path, exclusive=False)
    other.execute("delete from v where id between 40 and 60")
    other.close()
    after = quantized_top(db, 5)
    assert len(after) == 5
    assert not set(after) & set(range(40, 61))


@pytest.mark.parametrize("preload", [False, True])
@pytest.mark.parametrize("qtype", QUANT_TYPES)
def test_quantized_stream_skips_deleted_rows(qtype: str, preload: bool) -> None:
    db = quantized_db(qtype, preload)
    db.execute("delete from v where id % 2 = 0")
    query = blob((50.0, 51.0, 52.0))
    streamed = [rowid for (rowid,) in db.all("select rowid from vector_quantize_scan_stream('v', 'e', ?)", (query,))]
    assert sorted(streamed) == sorted(existing(db))


def test_quantized_scan_skips_deleted_rows_of_a_without_rowid_table() -> None:
    db = turbosqlite.connect(":memory:")
    db.execute("create table v(id integer primary key, e blob) without rowid")
    db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in POINTS])
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
    db.execute("select vector_quantize('v', 'e')")
    db.execute("select vector_quantize_preload('v', 'e')")
    db.execute("delete from v where id between 48 and 52")
    after = quantized_top(db, 5)
    assert len(after) == 5
    assert not set(after) & set(range(48, 53))


RANKED_QUANT_TYPES = ["UINT8", "INT8"]
QUERY = (50.0, 51.0, 90.0)


def ranked(db: turbosqlite.Connection, k: int) -> list[int]:
    query = blob(QUERY)
    return [rowid for (rowid,) in db.all("select rowid from vector_quantize_scan('v', 'e', ?, ?)", (query, k))]


def streamed(db: turbosqlite.Connection) -> set[int]:
    query = blob(QUERY)
    return {rowid for (rowid,) in db.all("select rowid from vector_quantize_scan_stream('v', 'e', ?)", (query,))}


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_preloaded_quantized_copy_ranks_a_new_row(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.run("insert into v values (?, ?)", (1000, blob(QUERY)))
    assert ranked(db, 1) == [1000]


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_preloaded_quantized_copy_ranks_a_changed_row_by_its_new_vector(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.run("update v set e = ? where id = 1", (blob(QUERY),))
    assert ranked(db, 1) == [1]


@pytest.mark.parametrize("qtype", QUANT_TYPES)
def test_preloaded_quantized_stream_follows_inserts_deletes_and_updates(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.many("insert into v values (?, ?)", [(i, blob((float(i), 1.0, 2.0))) for i in range(1000, 1010)])
    db.execute("delete from v where id between 10 and 20")
    db.execute("update v set e = null where id = 30")
    db.execute("update v set id = 2000 where id = 31")
    assert streamed(db) == existing(db)


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_preloaded_quantized_copy_waits_for_commit(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.execute("begin")
    db.run("insert into v values (?, ?)", (1000, blob(QUERY)))
    ranked(db, 1)
    db.execute("commit")
    assert ranked(db, 1) == [1000]


@pytest.mark.parametrize("qtype", QUANT_TYPES)
def test_preloaded_quantized_copy_forgets_a_rolled_back_insert(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.execute("begin")
    db.run("insert into v values (?, ?)", (1000, blob(QUERY)))
    ranked(db, 1)
    db.execute("rollback")
    assert streamed(db) == existing(db)
    assert 1000 not in ranked(db, 5)


@pytest.mark.parametrize("qtype", QUANT_TYPES)
def test_preloaded_quantized_copy_follows_a_delete_of_every_row(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.execute("delete from v")
    db.many("insert into v values (?, ?)", [(i, blob((float(i), 1.0, 2.0))) for i in (7, 8, 9)])
    assert sorted(ranked(db, 10)) == [7, 8, 9]
    assert streamed(db) == {7, 8, 9}


@pytest.mark.parametrize("qtype", ["UINT8", "INT8"])
def test_preloaded_quantized_copy_widens_its_range_for_larger_values(qtype: str) -> None:
    db = quantized_db(qtype, preload=True)
    db.many("insert into v values (?, ?)", [(1001, blob((1000.0, 1000.0, 1000.0))), (1002, blob((2000.0, 2000.0, 2000.0)))])
    query = blob((2000.0, 2000.0, 2000.0))
    rows = [rowid for (rowid,) in db.all("select rowid from vector_quantize_scan('v', 'e', ?, 2)", (query,))]
    assert rows == [1002, 1001]


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_preloaded_quantized_copy_ranks_a_row_another_connection_appended(qtype: str, tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = quantized_db(qtype, preload=True, path=path)
    other = turbosqlite.connect(path, exclusive=False)
    other.run("insert into v values (?, ?)", (1000, blob(QUERY)))
    other.close()
    assert ranked(db, 1) == [1000]


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_preloaded_quantized_copy_ranks_a_row_another_connection_wrote_at_a_freed_rowid(qtype: str, tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = quantized_db(qtype, preload=True, path=path)
    db.execute("delete from v where id = 100")
    ranked(db, 1)
    other = turbosqlite.connect(path, exclusive=False)
    other.run("insert into v (e) values (?)", (blob(QUERY),))
    other.close()
    assert ranked(db, 1) == [100]


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_quantized_copy_on_disk_keeps_its_snapshot(qtype: str) -> None:
    db = quantized_db(qtype, preload=False)
    db.run("insert into v values (?, ?)", (1000, blob(QUERY)))
    assert 1000 not in ranked(db, 5)
    db.execute(f"select vector_quantize('v', 'e', 'qtype={qtype}')")
    assert ranked(db, 1) == [1000]


def test_float_and_quantized_copies_of_one_column_both_follow_writes() -> None:
    db = quantized_db("INT8", preload=True)
    db.execute("select vector_preload('v', 'e')")
    db.run("insert into v values (?, ?)", (1000, blob(QUERY)))
    exact = [rowid for (rowid,) in db.all("select rowid from vector_full_scan('v', 'e', ?, 1)", (blob(QUERY),))]
    assert exact == [1000]
    assert ranked(db, 1) == [1000]
    db.run("insert into v values (?, ?)", (1001, blob((50.0, 51.0, 89.0))))
    assert ranked(db, 2) == [1000, 1001]
    exact = [rowid for (rowid,) in db.all("select rowid from vector_full_scan('v', 'e', ?, 2)", (blob(QUERY),))]
    assert exact == [1000, 1001]


def tracked_db(qtype: str, path: str) -> turbosqlite.Connection:
    db = turbosqlite.connect(path, exclusive=False)
    db.execute("create table v(id integer primary key, e blob)")
    db.many("insert into v values (?, ?)", [(i, blob(p)) for i, p in POINTS])
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
    db.execute(f"select vector_quantize('v', 'e', 'qtype={qtype},track=1')")
    db.execute("select vector_quantize_preload('v', 'e')")
    return db


def write_elsewhere(path: str, *statements: tuple[str, tuple[object, ...]]) -> None:
    other = turbosqlite.connect(path, exclusive=False)
    for sql, args in statements:
        other.run(sql, args)
    other.close()


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_tracked_copy_ranks_a_row_another_connection_changed(qtype: str, tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = tracked_db(qtype, path)
    ranked(db, 1)
    write_elsewhere(path, ("update v set e = ? where id = 1", (blob(QUERY),)))
    assert ranked(db, 1) == [1]


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_untracked_copy_keeps_the_old_vector_of_a_row_another_connection_changed(qtype: str, tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = quantized_db(qtype, preload=True, path=path)
    ranked(db, 1)
    write_elsewhere(path, ("update v set e = ? where id = 1", (blob(QUERY),)))
    assert 1 not in ranked(db, 5)


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_tracked_copy_rebuilds_when_log_entries_it_needs_are_gone(qtype: str, tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = tracked_db(qtype, path)
    ranked(db, 1)
    write_elsewhere(
        path,
        ("update v set e = ? where id = 1", (blob(QUERY),)),
        ("insert into v values (?, ?)", (2000, blob((1.0, 2.0, 3.0)))),
        ("delete from vector0log_v_e where seq < (select max(seq) from vector0log_v_e)", ()),
    )
    assert ranked(db, 1) == [1]


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_tracked_copy_widens_its_range_for_a_row_another_connection_wrote(qtype: str, tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = tracked_db(qtype, path)
    ranked(db, 1)
    write_elsewhere(
        path,
        ("insert into v values (?, ?)", (1001, blob((1000.0, 1000.0, 1000.0)))),
        ("update v set e = ? where id = 1", (blob((2000.0, 2000.0, 2000.0)),)),
    )
    query = blob((2000.0, 2000.0, 2000.0))
    rows = [rowid for (rowid,) in db.all("select rowid from vector_quantize_scan('v', 'e', ?, 2)", (query,))]
    assert rows == [1, 1001]


@pytest.mark.parametrize("qtype", RANKED_QUANT_TYPES)
def test_preload_replays_writes_logged_since_the_snapshot(qtype: str, tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    tracked_db(qtype, path).close()
    write_elsewhere(path, ("update v set e = ? where id = 1", (blob(QUERY),)))
    db = turbosqlite.connect(path, exclusive=False)
    db.execute("select vector_init('v', 'e', 'type=FLOAT32,dimension=3,distance=L2')")
    db.execute("select vector_quantize_preload('v', 'e')")
    assert ranked(db, 1) == [1]


def test_write_log_keeps_its_newest_entries(tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = tracked_db("INT8", path)
    ranked(db, 1)
    other = turbosqlite.connect(path, exclusive=False)
    other.execute("begin")
    other.many("insert into v values (?, ?)", [(1000 + i, blob((1.0, 2.0, 3.0))) for i in range(140000)])
    other.run("update v set e = ? where id = 1", (blob(QUERY),))
    other.execute("commit")
    other.close()
    count, first, last = db.all("select count(*), min(seq), max(seq) from vector0log_v_e")[0]
    assert 131072 <= count <= 131072 + 1024
    assert first > 1
    assert last == 140001
    assert ranked(db, 1) == [1]


def test_write_log_follows_a_changed_rowid(tmp_path: Path) -> None:
    path = str(tmp_path / "v.db")
    db = tracked_db("INT8", path)
    ranked(db, 1)
    write_elsewhere(path, ("update v set e = ? where id = 1", (blob(QUERY),)), ("update v set id = 5000 where id = 1", ()))
    assert ranked(db, 1) == [5000]
    assert 1 not in ranked(db, 100)


def test_quantize_cleanup_removes_the_write_log(tmp_path: Path) -> None:
    db = tracked_db("INT8", str(tmp_path / "v.db"))
    db.execute("select vector_quantize_cleanup('v', 'e')")
    assert db.all("select name from sqlite_schema where name like 'vector0log%'") == []
    db.run("insert into v values (?, ?)", (1000, blob(QUERY)))
