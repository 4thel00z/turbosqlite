from pathlib import Path

import pytest

import turbosqlite

FIXTURE = Path(__file__).parent / "data" / "typed.parquet"


def has_parquet() -> bool:
    db = turbosqlite.connect(":memory:")
    return db.value("select count(*) from pragma_module_list where name = 'parquet'") == 1


pytestmark = pytest.mark.skipif(not has_parquet(), reason="built without the parquet feature")


def test_virtual_table_reads_typed_columns() -> None:
    db = turbosqlite.connect(":memory:")
    db.execute(f"create virtual table temp.t using parquet('{FIXTURE}')")
    assert db.one("select i32, i64, f32, name, bytes, price, items from t where rowid = 0") == (
        -7,
        -(2**63),
        1.5,
        "ada",
        b"\x00\x01",
        "123.45",
        "[1,null,3]",
    )
    assert db.value("select count(*) from t where i64 > 0") == 1


def test_functions_list_columns_and_rows() -> None:
    db = turbosqlite.connect(":memory:")
    assert db.value("select count(*) from parquet_schema(?)", (str(FIXTURE),)) == 15
    assert db.value("select value ->> 'name' from parquet_scan(?) where rowid = 0", (str(FIXTURE),)) == "ada"


def test_missing_file_raises() -> None:
    db = turbosqlite.connect(":memory:")
    with pytest.raises(turbosqlite.SqliteError, match="missing.parquet"):
        db.all("select * from parquet_schema('missing.parquet')")


async def test_async_scans_run() -> None:
    db = turbosqlite.connect_async(":memory:")
    await db.execute(f"create virtual table temp.t using parquet('{FIXTURE}')")
    for _ in range(3):
        assert await db.one("select count(*), max(name) from t") == (2, "ada")
    await db.close()
