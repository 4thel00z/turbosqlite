//! The table-valued functions `parquet_schema(path)` and `parquet_scan(path)`.

use std::ffi::c_int;

use std::sync::Arc;

use arrow_array::{ArrayRef, StructArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;

use super::columns::{json, Kind};
use super::vtab::{Cell, Cursor, IndexInfo, Table, Value};
use super::{failure, open, reader};
use crate::{ffi, Error, Result};

/// Plans a function call around the equality constraint on its hidden `path` column.
fn plan_path(info: &mut IndexInfo, path_column: c_int) -> Result<()> {
    let constraints: Vec<_> = info
        .constraints()
        .into_iter()
        .filter(|constraint| {
            constraint.column == path_column && constraint.op == ffi::SQLITE_INDEX_CONSTRAINT_EQ
        })
        .collect();
    if constraints.is_empty() {
        info.set_cost(1e12, 1);
        return Ok(());
    }
    let Some(usable) = constraints.iter().find(|constraint| constraint.usable) else {
        return Err(Error::new(
            ffi::SQLITE_CONSTRAINT,
            "parquet: path not usable here",
        ));
    };
    info.use_constraint(usable.index, 1, true);
    info.set_cost(10.0, 1000);
    Ok(())
}

fn path_argument(name: &str, args: Vec<Value>) -> Result<String> {
    match args.into_iter().next() {
        Some(Value::Text(path)) => Ok(path),
        _ => Err(Error::new(
            ffi::SQLITE_ERROR,
            format!("parquet: usage: select * from {name}('file.parquet')"),
        )),
    }
}

pub struct SchemaFunction;

struct SchemaRow {
    name: String,
    arrow_type: String,
    sqlite_type: &'static str,
    nullable: bool,
}

#[derive(Default)]
pub struct SchemaCursor {
    path: String,
    rows: Vec<SchemaRow>,
    row: usize,
}

impl Table for SchemaFunction {
    type Cursor = SchemaCursor;

    fn connect(_: &[String]) -> Result<(Self, String)> {
        let statement =
            "CREATE TABLE x(name TEXT, type TEXT, sqlite_type TEXT, nullable INTEGER, path HIDDEN)";
        Ok((Self, statement.to_owned()))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<()> {
        plan_path(info, 4)
    }

    fn open(&self) -> SchemaCursor {
        SchemaCursor::default()
    }
}

impl Cursor for SchemaCursor {
    type Table = SchemaFunction;

    fn filter(&mut self, _: &SchemaFunction, _: &str, args: Vec<Value>) -> Result<()> {
        self.path = path_argument("parquet_schema", args)?;
        let (_, metadata) = open(&self.path)?;
        self.rows = metadata
            .schema()
            .fields()
            .iter()
            .map(|field| SchemaRow {
                name: field.name().clone(),
                arrow_type: field.data_type().to_string(),
                sqlite_type: Kind::of(field.data_type()).declared(),
                nullable: field.is_nullable(),
            })
            .collect();
        self.row = 0;
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        self.row += 1;
        Ok(())
    }

    fn eof(&self) -> bool {
        self.row >= self.rows.len()
    }

    fn column(&self, column: usize) -> Cell<'_> {
        let Some(row) = self.rows.get(self.row) else {
            return Cell::Null;
        };
        match column {
            0 => Cell::Text(&row.name),
            1 => Cell::Text(&row.arrow_type),
            2 => Cell::Text(row.sqlite_type),
            3 => Cell::Integer(i64::from(row.nullable)),
            4 => Cell::Text(&self.path),
            _ => Cell::Null,
        }
    }

    fn rowid(&self) -> i64 {
        i64::try_from(self.row).unwrap_or(i64::MAX)
    }
}

pub struct ScanFunction;

#[derive(Default)]
pub struct ScanCursor {
    path: String,
    reader: Option<ParquetRecordBatchReader>,
    rows: Vec<Option<String>>,
    row: usize,
    rowid: i64,
}

impl ScanCursor {
    fn load(&mut self) -> Result<()> {
        self.row = 0;
        self.rows.clear();
        while self.rows.is_empty() {
            let Some(reader) = self.reader.as_mut() else {
                return Ok(());
            };
            let Some(batch) = reader.next() else {
                self.reader = None;
                return Ok(());
            };
            let batch = batch.map_err(|error| failure(&self.path, error))?;
            let array: ArrayRef = Arc::new(StructArray::from(batch));
            self.rows = json(&array).map_err(|error| failure(&self.path, error))?;
        }
        Ok(())
    }
}

impl Table for ScanFunction {
    type Cursor = ScanCursor;

    fn connect(_: &[String]) -> Result<(Self, String)> {
        Ok((Self, "CREATE TABLE x(value TEXT, path HIDDEN)".to_owned()))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<()> {
        plan_path(info, 1)
    }

    fn open(&self) -> ScanCursor {
        ScanCursor::default()
    }
}

impl Cursor for ScanCursor {
    type Table = ScanFunction;

    fn filter(&mut self, _: &ScanFunction, _: &str, args: Vec<Value>) -> Result<()> {
        self.path = path_argument("parquet_scan", args)?;
        let (file, metadata) = open(&self.path)?;
        let columns: Vec<usize> = (0..metadata.schema().fields().len()).collect();
        let groups: Vec<usize> = (0..metadata.metadata().num_row_groups()).collect();
        self.reader = Some(reader(&self.path, file, metadata, &columns, groups)?);
        self.rowid = 0;
        self.load()
    }

    fn next(&mut self) -> Result<()> {
        self.row += 1;
        self.rowid += 1;
        if self.row < self.rows.len() {
            return Ok(());
        }
        self.load()
    }

    fn eof(&self) -> bool {
        self.row >= self.rows.len()
    }

    fn column(&self, column: usize) -> Cell<'_> {
        match column {
            0 => self
                .rows
                .get(self.row)
                .and_then(Option::as_deref)
                .map_or(Cell::Null, Cell::Text),
            1 => Cell::Text(&self.path),
            _ => Cell::Null,
        }
    }

    fn rowid(&self) -> i64 {
        self.rowid
    }
}
