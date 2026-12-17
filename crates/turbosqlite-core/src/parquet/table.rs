//! The `parquet` module: `CREATE VIRTUAL TABLE t USING parquet('file.parquet')`.

use std::collections::HashSet;
use std::ffi::c_int;

use arrow_schema::{Schema, SchemaRef};
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;

use super::columns::{Cells, Kind};
use super::prune::{self, Filter, Op};
use super::vtab::{Cell, Cursor, IndexInfo, Table, Value};
use super::{dequote, failure, open, reader};
use crate::{ffi, Error, Result};

const USAGE: &str = "parquet: usage: CREATE VIRTUAL TABLE name USING parquet('file.parquet')";

pub struct ParquetTable {
    path: String,
    schema: SchemaRef,
    kinds: Vec<Kind>,
    rows: i64,
}

/// Whether two schemas have the same column names and types, ignoring
/// nullability and field metadata.
fn same_columns(left: &Schema, right: &Schema) -> bool {
    left.fields().len() == right.fields().len()
        && left
            .fields()
            .iter()
            .zip(right.fields())
            .all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type())
}

/// The CREATE TABLE statement for a file's top-level columns.
pub fn declaration(path: &str, schema: &Schema) -> Result<String> {
    let mut seen = HashSet::new();
    for field in schema.fields() {
        if !seen.insert(field.name().to_ascii_lowercase()) {
            return Err(failure(
                path,
                format!(
                    "two columns are named {:?} when case is ignored; read the file with parquet_scan()",
                    field.name()
                ),
            ));
        }
    }
    let columns: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| {
            let name = field.name().replace('"', "\"\"");
            format!("\"{name}\" {}", Kind::of(field.data_type()).declared())
        })
        .collect();
    Ok(format!("CREATE TABLE x({})", columns.join(", ")))
}

/// The columns a scan reads and the constraints passed to xFilter, carried
/// from xBestIndex as idxStr.
struct Plan {
    columns_used: u64,
    filters: Vec<(usize, Op)>,
}

impl Plan {
    fn encode(&self) -> String {
        let filters: String = self
            .filters
            .iter()
            .map(|(column, op)| format!(";{column}:{}", op.to_sqlite()))
            .collect();
        format!("{:x}{filters}", self.columns_used)
    }

    fn decode(text: &str) -> Result<Self> {
        let malformed = || {
            Error::new(
                ffi::SQLITE_ERROR,
                format!("parquet: malformed plan {text:?}"),
            )
        };
        let mut parts = text.split(';');
        let columns_used = parts
            .next()
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
            .ok_or_else(malformed)?;
        let filters = parts
            .map(|part| {
                let (column, op) = part.split_once(':')?;
                let column = column.parse().ok()?;
                let op = Op::from_sqlite(op.parse().ok()?)?;
                Some((column, op))
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(malformed)?;
        Ok(Self {
            columns_used,
            filters,
        })
    }

    /// The column indexes the statement reads. Bit 63 of colUsed stands for
    /// column 63 and every column after it.
    fn columns(&self, count: usize) -> Vec<usize> {
        (0..count)
            .filter(|&column| self.columns_used & (1 << column.min(63)) != 0)
            .collect()
    }
}

impl Table for ParquetTable {
    type Cursor = TableCursor;

    fn connect(args: &[String]) -> Result<(Self, String)> {
        let [_, _, _, argument] = args else {
            return Err(Error::new(ffi::SQLITE_ERROR, USAGE));
        };
        let path = dequote(argument);
        let (_, metadata) = open(&path)?;
        let schema = SchemaRef::clone(metadata.schema());
        let statement = declaration(&path, &schema)?;
        let kinds = schema
            .fields()
            .iter()
            .map(|field| Kind::of(field.data_type()))
            .collect();
        let rows = metadata.metadata().file_metadata().num_rows();
        let table = Self {
            path,
            schema,
            kinds,
            rows,
        };
        Ok((table, statement))
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<()> {
        let mut plan = Plan {
            columns_used: info.columns_used(),
            filters: Vec::new(),
        };
        for constraint in info.constraints() {
            if !constraint.usable {
                continue;
            }
            let Some(op) = Op::from_sqlite(constraint.op) else {
                continue;
            };
            let Ok(column) = usize::try_from(constraint.column) else {
                continue;
            };
            let Some(field) = self.schema.fields().get(column) else {
                continue;
            };
            if !prune::supported(field.data_type()) || !info.binary_collation(constraint.index) {
                continue;
            }
            plan.filters.push((column, op));
            let argument = c_int::try_from(plan.filters.len()).unwrap_or(c_int::MAX);
            info.use_constraint(constraint.index, argument, false);
        }
        let rows = self.rows.max(1);
        let cost = rows as f64 / (1 + plan.filters.len()) as f64;
        info.set_plan(&plan.encode(), cost, rows)
    }

    fn open(&self) -> TableCursor {
        TableCursor::default()
    }
}

#[derive(Default)]
pub struct TableCursor {
    reader: Option<ParquetRecordBatchReader>,
    path: String,
    kinds: Vec<Kind>,
    columns: Vec<usize>,
    cells: Vec<Option<Cells>>,
    rows: usize,
    row: usize,
    groups: Vec<(i64, i64)>,
    group: usize,
    offset: i64,
}

impl TableCursor {
    fn load(&mut self) -> Result<()> {
        self.row = 0;
        self.rows = 0;
        let Some(reader) = self.reader.as_mut() else {
            return Ok(());
        };
        let Some(batch) = reader.next() else {
            self.reader = None;
            return Ok(());
        };
        let batch = batch.map_err(|error| failure(&self.path, error))?;
        let mut cells: Vec<Option<Cells>> = self.kinds.iter().map(|_| None).collect();
        for (position, &column) in self.columns.iter().enumerate() {
            let converted = Cells::convert(self.kinds[column], batch.column(position))
                .map_err(|error| failure(&self.path, error))?;
            cells[column] = Some(converted);
        }
        self.cells = cells;
        self.rows = batch.num_rows();
        if self.rows == 0 {
            return self.load();
        }
        Ok(())
    }

    fn settle(&mut self) {
        while let Some(&(_, length)) = self.groups.get(self.group) {
            if self.offset < length {
                return;
            }
            self.offset -= length;
            self.group += 1;
        }
    }
}

impl Cursor for TableCursor {
    type Table = ParquetTable;

    fn filter(&mut self, table: &ParquetTable, plan: &str, args: Vec<Value>) -> Result<()> {
        let plan = Plan::decode(plan)?;
        let (file, metadata) = open(&table.path)?;
        if !same_columns(metadata.schema(), &table.schema) {
            return Err(failure(
                &table.path,
                "the file's columns changed since the table was opened; drop and recreate the table",
            ));
        }
        let filters: Vec<Filter> = plan
            .filters
            .iter()
            .zip(args)
            .map(|(&(column, op), value)| Filter { column, op, value })
            .collect();
        let selected =
            prune::row_groups(&metadata, &filters).map_err(|error| failure(&table.path, error))?;
        let mut start = 0;
        let starts: Vec<(i64, i64)> = metadata
            .metadata()
            .row_groups()
            .iter()
            .map(|group| {
                let span = (start, group.num_rows());
                start += group.num_rows();
                span
            })
            .collect();
        self.groups = selected
            .iter()
            .filter_map(|&group| starts.get(group).copied())
            .collect();
        self.group = 0;
        self.offset = 0;
        self.settle();
        self.path.clone_from(&table.path);
        self.kinds.clone_from(&table.kinds);
        self.columns = plan.columns(table.kinds.len());
        self.reader = Some(reader(
            &table.path,
            file,
            metadata,
            &self.columns,
            selected,
        )?);
        self.load()
    }

    fn next(&mut self) -> Result<()> {
        self.row += 1;
        self.offset += 1;
        self.settle();
        if self.row < self.rows {
            return Ok(());
        }
        self.load()
    }

    fn eof(&self) -> bool {
        self.row >= self.rows
    }

    fn column(&self, column: usize) -> Cell<'_> {
        self.cells
            .get(column)
            .and_then(Option::as_ref)
            .map_or(Cell::Null, |cells| cells.cell(self.row))
    }

    fn rowid(&self) -> i64 {
        self.groups
            .get(self.group)
            .map_or(0, |&(start, _)| start + self.offset)
    }
}

#[cfg(test)]
mod tests {
    use super::{Op, Plan};

    #[test]
    fn plan_round_trips() -> crate::Result<()> {
        let plan = Plan {
            columns_used: u64::MAX,
            filters: vec![(0, Op::Eq), (70, Op::Le)],
        };
        let decoded = Plan::decode(&plan.encode())?;
        assert_eq!(decoded.columns_used, u64::MAX);
        assert_eq!(decoded.filters, plan.filters);
        Ok(())
    }

    #[test]
    fn bit_63_selects_every_later_column() {
        let plan = Plan {
            columns_used: (1 << 63) | 0b101,
            filters: Vec::new(),
        };
        let columns = plan.columns(66);
        assert_eq!(columns, vec![0, 2, 63, 64, 65]);
        assert!(Plan::decode("zz").is_err());
    }
}
