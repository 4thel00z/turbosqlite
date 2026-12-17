//! How Arrow columns map onto SQLite values.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float64Array, Int64Array, StringArray, UInt64Array,
};
use arrow_json::writer::{make_encoder, EncoderOptions};
use arrow_schema::{ArrowError, DataType, Field, FieldRef};

use super::vtab::Cell;

/// The SQLite storage class a column's values are returned as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Integer,
    Unsigned,
    Real,
    Text,
    Blob,
    Json,
    Null,
}

impl Kind {
    pub fn of(data_type: &DataType) -> Self {
        match data_type {
            DataType::Null => Self::Null,
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32 => Self::Integer,
            DataType::UInt64 => Self::Unsigned,
            DataType::Float16 | DataType::Float32 | DataType::Float64 => Self::Real,
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => Self::Blob,
            DataType::Dictionary(_, value) => Self::of(value),
            DataType::RunEndEncoded(_, value) => Self::of(value.data_type()),
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Struct(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _) => Self::Json,
            _ => Self::Text,
        }
    }

    /// The column type in the declared schema, which also sets its affinity.
    pub fn declared(self) -> &'static str {
        match self {
            Self::Integer | Self::Unsigned => "INTEGER",
            Self::Real => "REAL",
            Self::Text | Self::Json => "TEXT",
            Self::Blob => "BLOB",
            Self::Null => "",
        }
    }
}

/// One column of a record batch, converted for reading cell by cell.
pub enum Cells {
    Integer(Int64Array),
    Unsigned(UInt64Array),
    Real(Float64Array),
    Text(StringArray),
    Blob(BinaryArray),
    Json(Vec<Option<String>>),
    Null,
}

impl Cells {
    pub fn convert(kind: Kind, array: &ArrayRef) -> Result<Self, ArrowError> {
        let cells = match kind {
            Kind::Integer => Self::Integer(
                cast(array, &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone(),
            ),
            Kind::Unsigned => Self::Unsigned(
                cast(array, &DataType::UInt64)?
                    .as_primitive::<UInt64Type>()
                    .clone(),
            ),
            Kind::Real => Self::Real(
                cast(array, &DataType::Float64)?
                    .as_primitive::<Float64Type>()
                    .clone(),
            ),
            Kind::Text => Self::Text(cast(array, &DataType::Utf8)?.as_string::<i32>().clone()),
            Kind::Blob => Self::Blob(cast(array, &DataType::Binary)?.as_binary::<i32>().clone()),
            Kind::Json => Self::Json(json(array)?),
            Kind::Null => Self::Null,
        };
        Ok(cells)
    }

    pub fn cell(&self, row: usize) -> Cell<'_> {
        match self {
            Self::Integer(array) if row < array.len() && array.is_valid(row) => {
                Cell::Integer(array.value(row))
            }
            Self::Unsigned(array) if row < array.len() && array.is_valid(row) => {
                let value = array.value(row);
                i64::try_from(value).map_or(Cell::Real(value as f64), Cell::Integer)
            }
            Self::Real(array) if row < array.len() && array.is_valid(row) => {
                Cell::Real(array.value(row))
            }
            Self::Text(array) if row < array.len() && array.is_valid(row) => {
                Cell::Text(array.value(row))
            }
            Self::Blob(array) if row < array.len() && array.is_valid(row) => {
                Cell::Blob(array.value(row))
            }
            Self::Json(rows) => rows
                .get(row)
                .and_then(Option::as_deref)
                .map_or(Cell::Null, Cell::Text),
            _ => Cell::Null,
        }
    }
}

fn cast(array: &ArrayRef, target: &DataType) -> Result<ArrayRef, ArrowError> {
    if array.data_type() == target {
        return Ok(Arc::clone(array));
    }
    arrow_cast::cast(array, target)
}

fn unpacked(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    match array.data_type() {
        DataType::Dictionary(_, value) => arrow_cast::cast(array, value),
        DataType::RunEndEncoded(_, value) => arrow_cast::cast(array, value.data_type()),
        _ => Ok(Arc::clone(array)),
    }
}

/// Encodes every value of `array` as JSON text, with SQL NULL for null values.
pub fn json(array: &ArrayRef) -> Result<Vec<Option<String>>, ArrowError> {
    let array = unpacked(array)?;
    let field: FieldRef = Arc::new(Field::new("value", array.data_type().clone(), true));
    let options = EncoderOptions::default().with_explicit_nulls(true);
    let mut encoder = make_encoder(&field, array.as_ref(), &options)?;
    let mut buffer = Vec::new();
    let rows = (0..array.len())
        .map(|row| {
            if array.is_null(row) {
                return None;
            }
            buffer.clear();
            encoder.encode(row, &mut buffer);
            Some(String::from_utf8_lossy(&buffer).into_owned())
        })
        .collect();
    Ok(rows)
}
