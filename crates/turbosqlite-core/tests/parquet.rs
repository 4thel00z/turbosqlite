//! The parquet virtual table and table-valued functions, over files written with ArrowWriter.

#![cfg(feature = "parquet")]

use std::error::Error;
use std::ffi::CStr;
use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array, Int64Array, LargeStringArray,
    RecordBatch, StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_array::{
    DurationSecondArray, IntervalYearMonthArray, Time64MicrosecondArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use turbosqlite_core::{ffi, Database};

type Outcome<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Debug, Clone, PartialEq)]
enum V {
    Null,
    I(i64),
    R(f64),
    T(String),
    B(Vec<u8>),
}

fn t(text: &str) -> V {
    V::T(text.to_owned())
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn scratch(name: &str) -> Outcome<PathBuf> {
    let dir = std::env::temp_dir().join(format!(
        "turbosqlite-parquet-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir)?;
    Ok(dir.join(name))
}

fn write(
    name: &str,
    batches: &[RecordBatch],
    schema: Arc<Schema>,
    group_rows: usize,
) -> Outcome<String> {
    let path = scratch(name)?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group_rows))
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut writer = ArrowWriter::try_new(File::create(&path)?, schema, Some(properties))?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.close()?;
    Ok(path.to_string_lossy().into_owned())
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Outcome<RecordBatch> {
    Ok(RecordBatch::try_from_iter(columns)?)
}

fn write_batch(name: &str, columns: Vec<(&str, ArrayRef)>, group_rows: usize) -> Outcome<String> {
    let batch = batch(columns)?;
    write(
        name,
        std::slice::from_ref(&batch),
        batch.schema(),
        group_rows,
    )
}

fn quoted(path: &str) -> String {
    format!("'{}'", path.replace('\'', "''"))
}

fn query(db: &Database, sql: &str, params: &[&str]) -> Outcome<Vec<Vec<V>>> {
    let statement = db.prepare(sql)?;
    let raw = statement.raw();
    let result = (|| -> Outcome<Vec<Vec<V>>> {
        for (index, param) in params.iter().enumerate() {
            // SAFETY: the statement is open and the text is copied by SQLite.
            let rc = unsafe {
                ffi::sqlite3_bind_text64(
                    raw,
                    i32::try_from(index + 1)?,
                    param.as_ptr().cast(),
                    param.len() as u64,
                    ffi::SQLITE_TRANSIENT,
                    ffi::SQLITE_UTF8,
                )
            };
            if rc != ffi::SQLITE_OK {
                return Err(db.error(rc).into());
            }
        }
        let mut rows = Vec::new();
        loop {
            // SAFETY: the statement is open and used by this thread only.
            let rc = unsafe { ffi::sqlite3_step(raw) };
            if rc == ffi::SQLITE_DONE {
                return Ok(rows);
            }
            if rc != ffi::SQLITE_ROW {
                return Err(db.error(rc).into());
            }
            // SAFETY: the statement has a current row.
            let count = unsafe { ffi::sqlite3_column_count(raw) };
            let row = (0..count)
                .map(|column| unsafe { cell(raw, column) })
                .collect();
            rows.push(row);
        }
    })();
    // SAFETY: the statement is not used after this.
    unsafe { statement.finalize() };
    result
}

/// # Safety
/// `raw` has a current row with at least `column + 1` columns.
unsafe fn cell(raw: *mut ffi::sqlite3_stmt, column: i32) -> V {
    match ffi::sqlite3_column_type(raw, column) {
        ffi::SQLITE_INTEGER => V::I(ffi::sqlite3_column_int64(raw, column)),
        ffi::SQLITE_FLOAT => V::R(ffi::sqlite3_column_double(raw, column)),
        ffi::SQLITE_TEXT => {
            let text = ffi::sqlite3_column_text(raw, column);
            V::T(CStr::from_ptr(text.cast()).to_string_lossy().into_owned())
        }
        ffi::SQLITE_BLOB => {
            let blob = ffi::sqlite3_column_blob(raw, column).cast::<u8>();
            let length = usize::try_from(ffi::sqlite3_column_bytes(raw, column)).unwrap_or(0);
            if blob.is_null() {
                return V::B(Vec::new());
            }
            V::B(std::slice::from_raw_parts(blob, length).to_vec())
        }
        _ => V::Null,
    }
}

fn error_message(db: &Database, sql: &str, params: &[&str]) -> Outcome<String> {
    match query(db, sql, params) {
        Ok(rows) => Err(format!("expected an error from {sql}, got {rows:?}").into()),
        Err(error) => Ok(error.to_string()),
    }
}

fn typed_file() -> Outcome<String> {
    let mut list = ListBuilder::new(Int32Builder::new());
    list.append_value([Some(1), None, Some(3)]);
    list.append_null();
    let point = StructArray::from(vec![
        (
            Arc::new(Field::new("x", DataType::Int32, true)),
            Arc::new(Int32Array::from(vec![Some(1), None])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("label", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("a"), Some("b")])) as ArrayRef,
        ),
    ]);
    let dictionary: DictionaryArray<Int32Type> = vec![Some("red"), None].into_iter().collect();
    write_batch(
        "typed.parquet",
        vec![
            ("i32", Arc::new(Int32Array::from(vec![Some(-7), None]))),
            ("i64", Arc::new(Int64Array::from(vec![i64::MIN, i64::MAX]))),
            ("u64", Arc::new(UInt64Array::from(vec![5, u64::MAX]))),
            ("f32", Arc::new(Float32Array::from(vec![1.5, -0.25]))),
            (
                "flag",
                Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
            ),
            ("name", Arc::new(StringArray::from(vec![Some("ada"), None]))),
            ("large", Arc::new(LargeStringArray::from(vec!["l1", "l2"]))),
            (
                "bytes",
                Arc::new(BinaryArray::from(vec![&b"\x00\x01"[..], b""])),
            ),
            (
                "fixed",
                Arc::new(FixedSizeBinaryArray::try_from_iter(
                    vec![b"ab", b"cd"].into_iter(),
                )?),
            ),
            (
                "price",
                Arc::new(Decimal128Array::from(vec![12345, -5]).with_precision_and_scale(10, 2)?),
            ),
            (
                "at",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![0, 1_700_000_000_000_000])
                        .with_timezone("UTC"),
                ),
            ),
            ("day", Arc::new(Date32Array::from(vec![0, 19723]))),
            ("items", Arc::new(list.finish())),
            ("point", Arc::new(point)),
            ("color", Arc::new(dictionary)),
        ],
        1024,
    )
}

#[test]
fn every_type_maps_to_a_sqlite_value() -> Outcome {
    let path = typed_file()?;
    let db = Database::open(":memory:")?;
    db.exec(&format!(
        "create virtual table temp.t using parquet({})",
        quoted(&path)
    ))?;
    let rows = query(&db, "select * from t order by rowid", &[])?;
    assert_eq!(
        rows[0],
        vec![
            V::I(-7),
            V::I(i64::MIN),
            V::I(5),
            V::R(1.5),
            V::I(1),
            t("ada"),
            t("l1"),
            V::B(vec![0, 1]),
            V::B(b"ab".to_vec()),
            t("123.45"),
            t("1970-01-01T00:00:00Z"),
            t("1970-01-01"),
            t("[1,null,3]"),
            t(r#"{"x":1,"label":"a"}"#),
            t("red"),
        ]
    );
    assert_eq!(
        rows[1],
        vec![
            V::Null,
            V::I(i64::MAX),
            V::R(u64::MAX as f64),
            V::R(-0.25),
            V::I(0),
            V::Null,
            t("l2"),
            V::B(Vec::new()),
            V::B(b"cd".to_vec()),
            t("-0.05"),
            t("2023-11-14T22:13:20Z"),
            t("2024-01-01"),
            V::Null,
            t(r#"{"x":null,"label":"b"}"#),
            V::Null,
        ]
    );
    let types = query(
        &db,
        "select type from pragma_table_xinfo('t') order by cid",
        &[],
    )?;
    let declared: Vec<V> = types.into_iter().flatten().collect();
    assert_eq!(declared[0], t("INTEGER"));
    assert_eq!(declared[3], t("REAL"));
    assert_eq!(declared[7], t("BLOB"));
    assert_eq!(declared[13], t("TEXT"));
    Ok(())
}

#[test]
fn temporal_types_are_text() -> Outcome {
    let path = write_batch(
        "temporal.parquet",
        vec![
            (
                "clock",
                Arc::new(Time64MicrosecondArray::from(vec![3_723_000_001])),
            ),
            ("wait", Arc::new(DurationSecondArray::from(vec![90]))),
            ("span", Arc::new(IntervalYearMonthArray::from(vec![14]))),
            (
                "local",
                Arc::new(
                    TimestampMillisecondArray::from(vec![1_700_000_000_000])
                        .with_timezone("America/New_York"),
                ),
            ),
            (
                "naive",
                Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_000])),
            ),
        ],
        10,
    )?;
    let db = Database::open(":memory:")?;
    db.exec(&format!(
        "create virtual table temp.tt using parquet({})",
        quoted(&path)
    ))?;
    let rows = query(
        &db,
        "select *, datetime(local), datetime(naive) from tt",
        &[],
    )?;
    assert_eq!(
        rows,
        vec![vec![
            t("01:02:03.000001"),
            t("PT90S"),
            t("1 years 2 mons"),
            t("2023-11-14T17:13:20-05:00"),
            t("2023-11-14T22:13:20"),
            t("2023-11-14 22:13:20"),
            t("2023-11-14 22:13:20"),
        ]]
    );
    Ok(())
}

#[test]
fn parquet_schema_lists_columns() -> Outcome {
    let path = typed_file()?;
    let db = Database::open(":memory:")?;
    let rows = query(
        &db,
        "select name, type, sqlite_type, nullable from parquet_schema(?) where name in ('i32', 'price', 'items')",
        &[&path],
    )?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], vec![t("i32"), t("Int32"), t("INTEGER"), V::I(1)]);
    assert_eq!(rows[1][0], t("price"));
    assert_eq!(rows[1][2], t("TEXT"));
    assert_eq!(rows[2][2], t("TEXT"));
    let joined = query(
        &db,
        "select count(*) from (select ? as p) as files, parquet_schema(files.p)",
        &[&path],
    )?;
    assert_eq!(joined, vec![vec![V::I(15)]]);
    Ok(())
}

#[test]
fn parquet_scan_returns_json_rows() -> Outcome {
    let path = write_batch(
        "scan.parquet",
        vec![
            ("a", Arc::new(Int32Array::from(vec![Some(1), None]))),
            ("b", Arc::new(StringArray::from(vec!["x", "y"]))),
        ],
        1,
    )?;
    let db = Database::open(":memory:")?;
    let rows = query(
        &db,
        "select rowid, value, value ->> 'b' from parquet_scan(?)",
        &[&path],
    )?;
    assert_eq!(
        rows,
        vec![
            vec![V::I(0), t(r#"{"a":1,"b":"x"}"#), t("x")],
            vec![V::I(1), t(r#"{"a":null,"b":"y"}"#), t("y")],
        ]
    );
    Ok(())
}

#[test]
fn wide_files_read_columns_past_63() -> Outcome {
    let columns: Vec<(String, ArrayRef)> = (0..70)
        .map(|index| {
            let values: Vec<i64> = (0..10).map(|row| row * 100 + index).collect();
            (
                format!("c{index}"),
                Arc::new(Int64Array::from(values)) as ArrayRef,
            )
        })
        .collect();
    let batch = RecordBatch::try_from_iter(columns)?;
    let path = write(
        "wide.parquet",
        std::slice::from_ref(&batch),
        batch.schema(),
        4,
    )?;
    let db = Database::open(":memory:")?;
    db.exec(&format!(
        "create virtual table temp.w using parquet({})",
        quoted(&path)
    ))?;
    let rows = query(&db, "select c1, c63, c69, c64 from w where rowid = 3", &[])?;
    assert_eq!(rows, vec![vec![V::I(301), V::I(363), V::I(369), V::I(364)]]);
    let rows = query(&db, "select sum(c68) from w", &[])?;
    assert_eq!(rows, vec![vec![V::I(4500 + 680)]]);
    Ok(())
}

fn numbers_file(rows: i64, group_rows: usize) -> Outcome<String> {
    let ids: Vec<i64> = (0..rows).collect();
    let reals: Vec<f64> = ids.iter().map(|id| *id as f64 / 4.0).collect();
    let words: Vec<String> = ids
        .iter()
        .map(|id| match id {
            4000..4250 => format!("\u{1F600}{id:05}"),
            _ => format!("w{id:05}"),
        })
        .collect();
    let scattered: Vec<Option<i64>> = ids
        .iter()
        .map(|id| (id % 7 != 0).then_some((id * 7919) % 1000))
        .collect();
    write_batch(
        "numbers.parquet",
        vec![
            ("id", Arc::new(Int64Array::from(ids))),
            ("real", Arc::new(Float64Array::from(reals))),
            ("word", Arc::new(StringArray::from(words))),
            ("scattered", Arc::new(Int64Array::from(scattered))),
        ],
        group_rows,
    )
}

#[test]
fn filtered_scans_match_a_plain_table() -> Outcome {
    let path = numbers_file(5000, 250)?;
    let db = Database::open(":memory:")?;
    db.exec(&format!(
        "create virtual table temp.n using parquet({})",
        quoted(&path)
    ))?;
    db.exec("create table plain as select rowid as rid, * from n")?;
    let rowids = query(&db, "select count(*) from plain where rid != id", &[])?;
    assert_eq!(rowids, vec![vec![V::I(0)]]);
    let predicates = [
        "id = 1234",
        "id = -1",
        "id > 4990",
        "id >= 4999",
        "id < 3",
        "id <= 0",
        "id between 700 and 1301",
        "id > 1200.5 and id < 1260.0",
        "id = 1234.0",
        "id = '1234'",
        "real >= 600.25 and real < 601",
        "real = 2",
        "word = 'w03000'",
        "word > 'w04990'",
        "word < 'w00002'",
        "word = 'zzz'",
        "word >= 'w01' and word < 'w011'",
        "word = 3000",
        "scattered = 0",
        "scattered < 5",
        "scattered is null and id < 100",
        "word < cast(x'ff' as text)",
        "word > cast(x'f09f' as text)",
        "word = '\u{1F600}04100'",
        "id = 10 or id = 4000",
        "id in (5, 2500, 4999)",
    ];
    for predicate in predicates {
        let expected = query(
            &db,
            &format!(
                "select rid, id, real, word, scattered from plain where {predicate} order by rid"
            ),
            &[],
        )?;
        let actual = query(
            &db,
            &format!(
                "select rowid, id, real, word, scattered from n where {predicate} order by rowid"
            ),
            &[],
        )?;
        assert_eq!(actual, expected, "{predicate}");
    }
    let count = query(&db, "select count(*) from n", &[])?;
    assert_eq!(count, vec![vec![V::I(5000)]]);
    let joined = query(
        &db,
        "select count(*) from n as a join n as b on a.id = b.id + 1 where b.id < 300",
        &[],
    )?;
    assert_eq!(joined, vec![vec![V::I(300)]]);
    Ok(())
}

#[test]
fn files_without_row_groups_are_empty() -> Outcome {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let path = write("empty.parquet", &[], schema, 10)?;
    let db = Database::open(":memory:")?;
    db.exec(&format!(
        "create virtual table temp.e using parquet({})",
        quoted(&path)
    ))?;
    assert_eq!(
        query(&db, "select count(*) from e", &[])?,
        vec![vec![V::I(0)]]
    );
    assert_eq!(
        query(&db, "select * from e where id = 1", &[])?,
        Vec::<Vec<V>>::new()
    );
    assert_eq!(
        query(&db, "select count(*) from parquet_scan(?)", &[&path])?,
        vec![vec![V::I(0)]]
    );
    Ok(())
}

#[test]
fn a_corrupt_column_chunk_fails_the_scan_not_the_open() -> Outcome {
    let path = numbers_file(2000, 500)?;
    let metadata = ArrowReaderMetadata::load(&File::open(&path)?, ArrowReaderOptions::new())?;
    let mut bytes = fs::read(&path)?;
    for column in metadata.metadata().row_group(0).columns() {
        let (start, length) = column.byte_range();
        let (start, length) = (usize::try_from(start)?, usize::try_from(length)?);
        for byte in &mut bytes[start + length / 2..start + length] {
            *byte ^= 0x5a;
        }
    }
    fs::write(&path, &bytes)?;
    let db = Database::open(":memory:")?;
    db.exec(&format!(
        "create virtual table temp.k using parquet({})",
        quoted(&path)
    ))?;
    for sql in [
        "select sum(id), count(word), sum(real), sum(scattered) from k",
        "select count(*) from k where id < 10",
    ] {
        let message = error_message(&db, sql, &[])?;
        assert!(message.contains("parquet:"), "{message}");
    }
    let message = error_message(&db, "select count(value) from parquet_scan(?)", &[&path])?;
    assert!(message.contains("parquet:"), "{message}");
    let rows = query(&db, "select count(*) from k where id >= 500", &[])?;
    assert_eq!(rows, vec![vec![V::I(1500)]]);
    Ok(())
}

#[test]
fn broken_and_missing_files_are_errors() -> Outcome {
    let good = numbers_file(2000, 500)?;
    let bytes = fs::read(&good)?;
    let truncated = scratch("truncated.parquet")?;
    fs::write(&truncated, &bytes[..bytes.len() / 2])?;
    let garbage = scratch("garbage.parquet")?;
    let mut noise = bytes.clone();
    for byte in noise.iter_mut().skip(4).take(bytes.len() - 64) {
        *byte = byte.wrapping_mul(31).wrapping_add(7);
    }
    fs::write(&garbage, &noise)?;
    let db = Database::open(":memory:")?;
    for path in [
        truncated,
        garbage,
        PathBuf::from("/nonexistent/missing.parquet"),
    ] {
        let path = path.to_string_lossy().into_owned();
        let message = error_message(&db, "select count(*) from parquet_scan(?)", &[&path])?;
        assert!(message.contains("parquet:"), "{message}");
        let created = db.exec(&format!(
            "create virtual table temp.b using parquet({})",
            quoted(&path)
        ));
        if created.is_ok() {
            let message = error_message(&db, "select sum(id), count(word) from b", &[])?;
            assert!(message.contains("parquet:"), "{message}");
            db.exec("drop table temp.b")?;
        }
    }
    let missing = error_message(
        &db,
        "select * from parquet_schema('/nonexistent/x.parquet')",
        &[],
    )?;
    assert!(missing.contains("/nonexistent/x.parquet"), "{missing}");
    Ok(())
}

#[test]
fn column_names_are_quoted_and_case_collisions_rejected() -> Outcome {
    let path = write_batch(
        "names.parquet",
        vec![
            ("with space", Arc::new(Int32Array::from(vec![1]))),
            ("quote\"d", Arc::new(Int32Array::from(vec![2]))),
            ("select", Arc::new(Int32Array::from(vec![3]))),
        ],
        10,
    )?;
    let db = Database::open(":memory:")?;
    db.exec(&format!(
        "create virtual table temp.q using parquet({})",
        quoted(&path)
    ))?;
    let rows = query(
        &db,
        r#"select "with space", "quote""d", "select" from q"#,
        &[],
    )?;
    assert_eq!(rows, vec![vec![V::I(1), V::I(2), V::I(3)]]);

    let path = write_batch(
        "case.parquet",
        vec![
            ("A", Arc::new(Int32Array::from(vec![1]))),
            ("a", Arc::new(Int32Array::from(vec![2]))),
        ],
        10,
    )?;
    let Err(error) = db.exec(&format!(
        "create virtual table temp.c using parquet({})",
        quoted(&path)
    )) else {
        return Err("case-colliding names were accepted".into());
    };
    assert!(error.message.contains("parquet_scan"), "{}", error.message);
    let rows = query(&db, "select value from parquet_scan(?)", &[&path])?;
    assert_eq!(rows, vec![vec![t(r#"{"A":1,"a":2}"#)]]);
    Ok(())
}

#[test]
fn missing_arguments_are_errors() -> Outcome {
    let db = Database::open(":memory:")?;
    for sql in [
        "create virtual table temp.x using parquet",
        "create virtual table temp.x using parquet('a', 'b')",
    ] {
        let Err(error) = db.exec(sql) else {
            return Err(format!("{sql} succeeded").into());
        };
        assert!(error.message.contains("usage"), "{}", error.message);
    }
    let message = error_message(&db, "select * from parquet", &[])?;
    assert!(message.contains("usage"), "{message}");
    let message = error_message(&db, "select * from parquet_schema", &[])?;
    assert!(message.contains("usage"), "{message}");
    let message = error_message(&db, "select * from parquet_scan(null)", &[])?;
    assert!(message.contains("usage"), "{message}");
    Ok(())
}

#[test]
fn a_changed_file_is_reported() -> Outcome {
    let path = write_batch(
        "change.parquet",
        vec![("a", Arc::new(Int32Array::from(vec![1])))],
        10,
    )?;
    let db = Database::open(":memory:")?;
    db.exec(&format!(
        "create virtual table temp.c using parquet({})",
        quoted(&path)
    ))?;
    let batch = batch(vec![(
        "b",
        Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
    )])?;
    let mut writer = ArrowWriter::try_new(File::create(&path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let message = error_message(&db, "select * from c", &[])?;
    assert!(message.contains("recreate"), "{message}");
    Ok(())
}
