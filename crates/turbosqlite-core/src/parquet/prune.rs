//! Skips row groups whose min/max statistics rule out every row a constraint could match.

use std::cmp::Ordering;

use arrow_schema::{ArrowError, DataType};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;

use super::columns::{Cells, Kind};
use super::vtab::{Cell, Value};
use crate::ffi;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Eq,
    Gt,
    Ge,
    Lt,
    Le,
}

impl Op {
    pub fn from_sqlite(op: u8) -> Option<Self> {
        match op {
            ffi::SQLITE_INDEX_CONSTRAINT_EQ => Some(Self::Eq),
            ffi::SQLITE_INDEX_CONSTRAINT_GT => Some(Self::Gt),
            ffi::SQLITE_INDEX_CONSTRAINT_GE => Some(Self::Ge),
            ffi::SQLITE_INDEX_CONSTRAINT_LT => Some(Self::Lt),
            ffi::SQLITE_INDEX_CONSTRAINT_LE => Some(Self::Le),
            _ => None,
        }
    }

    pub fn to_sqlite(self) -> u8 {
        match self {
            Self::Eq => ffi::SQLITE_INDEX_CONSTRAINT_EQ,
            Self::Gt => ffi::SQLITE_INDEX_CONSTRAINT_GT,
            Self::Ge => ffi::SQLITE_INDEX_CONSTRAINT_GE,
            Self::Lt => ffi::SQLITE_INDEX_CONSTRAINT_LT,
            Self::Le => ffi::SQLITE_INDEX_CONSTRAINT_LE,
        }
    }
}

/// Whether statistics of this type order values the way SQLite compares them.
pub fn supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}

pub struct Filter {
    pub column: usize,
    pub op: Op,
    pub value: Value,
}

/// The row groups that may hold a row matching every filter.
pub fn row_groups(
    metadata: &ArrowReaderMetadata,
    filters: &[Filter],
) -> Result<Vec<usize>, ArrowError> {
    let groups = metadata.metadata().row_groups();
    let mut keep = vec![true; groups.len()];
    for filter in filters {
        let schema = metadata.schema();
        let field = schema.field(filter.column);
        let kind = Kind::of(field.data_type());
        let converter =
            StatisticsConverter::try_new(field.name(), schema, metadata.parquet_schema())?;
        let mins = Cells::convert(kind, &converter.row_group_mins(groups.iter())?)?;
        let maxes = Cells::convert(kind, &converter.row_group_maxes(groups.iter())?)?;
        for (group, kept) in keep.iter_mut().enumerate() {
            if excludes(filter, mins.cell(group), maxes.cell(group)) {
                *kept = false;
            }
        }
    }
    Ok(keep
        .iter()
        .enumerate()
        .filter(|(_, kept)| **kept)
        .map(|(group, _)| group)
        .collect())
}

fn excludes(filter: &Filter, min: Cell<'_>, max: Cell<'_>) -> bool {
    let (Some(low), Some(high)) = (compare(&filter.value, min), compare(&filter.value, max)) else {
        return false;
    };
    match filter.op {
        Op::Eq => low == Ordering::Less || high == Ordering::Greater,
        Op::Gt => high != Ordering::Less,
        Op::Ge => high == Ordering::Greater,
        Op::Lt => low != Ordering::Greater,
        Op::Le => low == Ordering::Less,
    }
}

/// Compares a constraint value with a statistic as SQLite would, or None when
/// they are of different storage classes.
fn compare(value: &Value, cell: Cell<'_>) -> Option<Ordering> {
    match (value, cell) {
        (Value::Integer(a), Cell::Integer(b)) => Some(a.cmp(&b)),
        (Value::Real(a), Cell::Real(b)) => a.partial_cmp(&b),
        (Value::Integer(a), Cell::Real(b)) => mixed(*a, b),
        (Value::Real(a), Cell::Integer(b)) => mixed(b, *a).map(Ordering::reverse),
        (Value::Text(a), Cell::Text(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        _ => None,
    }
}

/// Compares an integer with a float exactly, without rounding the integer.
fn mixed(integer: i64, real: f64) -> Option<Ordering> {
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if real.is_nan() {
        return None;
    }
    if real >= LIMIT {
        return Some(Ordering::Less);
    }
    if real < -LIMIT {
        return Some(Ordering::Greater);
    }
    let whole = real.trunc();
    match integer.cmp(&(whole as i64)) {
        Ordering::Equal => 0.0_f64.partial_cmp(&(real - whole)),
        other => Some(other),
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{compare, excludes, mixed, Filter, Op};
    use crate::parquet::vtab::{Cell, Value};

    fn filter(op: Op, value: i64) -> Filter {
        Filter {
            column: 0,
            op,
            value: Value::Integer(value),
        }
    }

    #[test]
    fn mixed_compares_exactly() {
        assert_eq!(mixed(3, 3.5), Some(Ordering::Less));
        assert_eq!(mixed(-3, -3.5), Some(Ordering::Greater));
        assert_eq!(mixed(3, 3.0), Some(Ordering::Equal));
        assert_eq!(mixed(i64::MAX, 9.3e18), Some(Ordering::Less));
        assert_eq!(
            mixed(i64::MAX - 1, 9_223_372_036_854_775_807.0),
            Some(Ordering::Less)
        );
        assert_eq!(mixed(0, f64::NAN), None);
    }

    #[test]
    fn excludes_only_groups_outside_the_range() {
        let (min, max) = (Cell::Integer(10), Cell::Integer(20));
        let cases = [
            (Op::Eq, 9, true),
            (Op::Eq, 10, false),
            (Op::Eq, 20, false),
            (Op::Eq, 21, true),
            (Op::Gt, 20, true),
            (Op::Gt, 19, false),
            (Op::Ge, 20, false),
            (Op::Ge, 21, true),
            (Op::Lt, 10, true),
            (Op::Lt, 11, false),
            (Op::Le, 10, false),
            (Op::Le, 9, true),
        ];
        for (op, value, excluded) in cases {
            assert_eq!(
                excludes(&filter(op, value), min, max),
                excluded,
                "{op:?} {value}"
            );
        }
    }

    #[test]
    fn row_groups_skips_groups_by_statistics() -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
        use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        use super::row_groups;

        let path =
            std::env::temp_dir().join(format!("turbosqlite-prune-{}.parquet", std::process::id()));
        let ids: Vec<i64> = (0..400).collect();
        let words: Vec<String> = ids.iter().map(|id| format!("w{id:03}")).collect();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            ("word", Arc::new(StringArray::from(words)) as ArrayRef),
        ])?;
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path)?,
            batch.schema(),
            Some(properties),
        )?;
        writer.write(&batch)?;
        writer.close()?;
        let metadata =
            ArrowReaderMetadata::load(&std::fs::File::open(&path)?, ArrowReaderOptions::new())?;
        let select = |filters: Vec<Filter>| row_groups(&metadata, &filters);
        let id = |op, value| Filter {
            column: 0,
            op,
            value: Value::Integer(value),
        };
        assert_eq!(select(vec![id(Op::Ge, 350)])?, vec![3]);
        assert_eq!(select(vec![id(Op::Eq, 150)])?, vec![1]);
        assert_eq!(select(vec![id(Op::Gt, 99), id(Op::Lt, 200)])?, vec![1]);
        assert_eq!(select(vec![id(Op::Gt, 1000)])?, Vec::<usize>::new());
        let word = Filter {
            column: 1,
            op: Op::Eq,
            value: Value::Text("w250".into()),
        };
        assert_eq!(select(vec![word])?, vec![2]);
        assert_eq!(select(Vec::new())?, vec![0, 1, 2, 3]);
        std::fs::remove_file(&path)?;
        Ok(())
    }

    #[test]
    fn different_storage_classes_never_exclude() {
        assert_eq!(compare(&Value::Text("5".into()), Cell::Integer(5)), None);
        let text = Filter {
            column: 0,
            op: Op::Eq,
            value: Value::Text("zzz".into()),
        };
        assert!(!excludes(&text, Cell::Integer(1), Cell::Integer(2)));
        assert!(!excludes(&filter(Op::Eq, 99), Cell::Null, Cell::Integer(2)));
    }
}
