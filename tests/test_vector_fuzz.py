import os
import struct
import tempfile
from pathlib import Path

import hypothesis.strategies as st
from hypothesis import HealthCheck, settings
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule

import turbosqlite

DIMENSION = 4
K = 6
ALL = 1000
QUERIES = [(0, 0, 0, 0), (3, -2, 1, 4), (-4, 4, -4, 4)]
SCHEMAS = [
    ("rowid", "doc text unique, e blob", ""),
    ("id", "id integer primary key, doc text unique, e blob", ""),
    ("id", "id integer primary key, doc text unique, e blob", " without rowid"),
]

keys = st.integers(min_value=1, max_value=30)
vectors = st.tuples(*[st.integers(min_value=-4, max_value=4)] * DIMENSION)


def pack(vector: tuple[int, ...]) -> bytes:
    return struct.pack(f"{DIMENSION}f", *vector)


def unpack(data: bytes) -> tuple[float, ...]:
    return struct.unpack(f"{DIMENSION}f", data[: DIMENSION * 4])


def squared_l2(a: tuple[float, ...], b: tuple[float, ...]) -> float:
    return sum((x - y) ** 2 for x, y in zip(a, b))


class PreloadedCopy(RuleBasedStateMachine):
    """Random writes, transactions and schema changes against a preloaded vector column."""

    def __init__(self) -> None:
        super().__init__()
        self.path = Path(tempfile.mkdtemp()) / "v.db"
        self.key = "rowid"
        self.in_transaction = False
        self.db: turbosqlite.Connection | None = None
        self.other: turbosqlite.Connection | None = None

    @initialize(schema=st.sampled_from(SCHEMAS), rows=st.lists(st.tuples(keys, vectors), min_size=5, max_size=40))
    def create(self, schema: tuple[str, str, str], rows: list[tuple[int, tuple[int, ...]]]) -> None:
        self.key, columns, suffix = schema
        self.db = turbosqlite.connect(str(self.path), exclusive=False)
        self.db.execute(f"create table v({columns}){suffix}")
        self.db.many(self.upsert_sql(), [(k, f"d{k}", pack(v)) for k, v in rows])
        self.db.execute(f"select vector_init('v', 'e', 'type=FLOAT32,dimension={DIMENSION},distance=SQUARED_L2')")
        self.wipe = self.db.prepare("delete from v")
        self.db.execute("select vector_preload('v', 'e')")
        self.other = turbosqlite.connect(str(self.path), exclusive=False)

    def upsert_sql(self) -> str:
        return f"insert or replace into v({self.key}, doc, e) values (?, ?, ?)"

    def connection(self) -> turbosqlite.Connection:
        if not self.db:
            raise RuntimeError("create() has not run")
        return self.db

    @rule(key=keys, vector=vectors)
    def insert(self, key: int, vector: tuple[int, ...]) -> None:
        self.connection().run(self.upsert_sql(), (key, f"d{key}", pack(vector)))

    @rule(key=keys, doc_key=keys, vector=vectors)
    def upsert_by_doc(self, key: int, doc_key: int, vector: tuple[int, ...]) -> None:
        self.connection().run(self.upsert_sql(), (key, f"d{doc_key}", pack(vector)))

    @rule(key=keys, vector=vectors)
    def update_vector(self, key: int, vector: tuple[int, ...]) -> None:
        self.connection().run(f"update v set e = ? where {self.key} = ?", (pack(vector), key))

    @rule(key=keys, new_key=keys)
    def move(self, key: int, new_key: int) -> None:
        self.connection().run(f"update or replace v set {self.key} = ? where {self.key} = ?", (new_key, key))

    @rule(key=keys)
    def delete(self, key: int) -> None:
        self.connection().run(f"delete from v where {self.key} = ?", (key,))

    @rule(modulus=st.integers(min_value=2, max_value=5), rest=st.integers(min_value=0, max_value=4))
    def delete_some(self, modulus: int, rest: int) -> None:
        self.connection().run(f"delete from v where {self.key} % ? = ?", (modulus, rest))

    @rule(key=keys, value=st.sampled_from([None, b"\x00"]))
    def unusable_vector(self, key: int, value: bytes | None) -> None:
        self.connection().run(f"update v set e = ? where {self.key} = ?", (value, key))

    @rule(start=st.integers(min_value=200, max_value=400), batch=st.lists(vectors, min_size=60, max_size=150))
    def insert_many(self, start: int, batch: list[tuple[int, ...]]) -> None:
        self.connection().many(self.upsert_sql(), [(start + i, f"d{start + i}", pack(v)) for i, v in enumerate(batch)])

    @rule()
    def delete_all_with_an_old_statement(self) -> None:
        self.wipe.run()

    @precondition(lambda self: not self.in_transaction)
    @rule()
    def begin(self) -> None:
        self.connection().execute("begin")
        self.in_transaction = True

    @precondition(lambda self: self.in_transaction)
    @rule(commit=st.booleans())
    def finish(self, commit: bool) -> None:
        self.connection().execute("commit" if commit else "rollback")
        self.in_transaction = False

    @precondition(lambda self: not self.in_transaction)
    @rule()
    def vacuum(self) -> None:
        self.connection().execute("vacuum")

    @precondition(lambda self: not self.in_transaction)
    @rule(key=keys, vector=vectors)
    def other_connection_writes(self, key: int, vector: tuple[int, ...]) -> None:
        if not self.other:
            raise RuntimeError("create() has not run")
        self.other.run(self.upsert_sql(), (key, f"d{key}", pack(vector)))

    @rule()
    def preload(self) -> None:
        self.connection().execute("select vector_preload('v', 'e')")

    @rule()
    def cleanup(self) -> None:
        self.connection().execute("select vector_preload_cleanup('v', 'e')")

    @invariant()
    def scan_matches_the_table(self) -> None:
        if not self.db:
            return
        rows = {
            key: unpack(e)
            for key, e in self.db.all(f"select {self.key}, e from v where length(e) >= ?", (DIMENSION * 4,))
        }
        for query in QUERIES:
            found = self.db.all(f"select rowid, distance from vector_full_scan('v', 'e', ?, {K})", (pack(query),))
            assert [d for _, d in found] == sorted(squared_l2(v, query) for v in rows.values())[:K]
            assert all(key in rows and squared_l2(rows[key], query) == d for key, d in found)
        found = dict(self.db.all(f"select rowid, distance from vector_full_scan('v', 'e', ?, {ALL})", (pack(QUERIES[1]),)))
        assert found == {key: squared_l2(v, QUERIES[1]) for key, v in rows.items()}

    def teardown(self) -> None:
        for connection in (self.db, self.other):
            if connection:
                connection.close()


PreloadedCopy.TestCase.settings = settings(
    max_examples=int(os.environ.get("TURBOSQLITE_FUZZ_EXAMPLES", "200")),
    stateful_step_count=40,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
TestPreloadedCopy = PreloadedCopy.TestCase
