//! Parquet files as SQLite virtual tables: the `parquet` module for CREATE VIRTUAL TABLE,
//! and the `parquet_schema` and `parquet_scan` table-valued functions.

mod columns;
mod functions;
mod prune;
mod table;
mod vtab;

use std::ffi::{c_int, CStr};
use std::fmt::Display;
use std::fs::File;
use std::ptr;

use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;

use crate::{ffi, Error, Result};

const BATCH_ROWS: usize = 2048;

static PARQUET: ffi::sqlite3_module = vtab::module::<table::ParquetTable>();
static PARQUET_SCHEMA: ffi::sqlite3_module = ffi::sqlite3_module {
    create: None,
    ..vtab::module::<functions::SchemaFunction>()
};
static PARQUET_SCAN: ffi::sqlite3_module = ffi::sqlite3_module {
    create: None,
    ..vtab::module::<functions::ScanFunction>()
};

/// Registers the three modules on a connection.
pub fn register(db: *mut ffi::sqlite3) -> c_int {
    let modules: [(&CStr, &ffi::sqlite3_module); 3] = [
        (c"parquet", &PARQUET),
        (c"parquet_schema", &PARQUET_SCHEMA),
        (c"parquet_scan", &PARQUET_SCAN),
    ];
    for (name, module) in modules {
        // SAFETY: db is open; the name and module are static.
        let rc = unsafe {
            ffi::sqlite3_create_module_v2(db, name.as_ptr(), module, ptr::null_mut(), None)
        };
        if rc != ffi::SQLITE_OK {
            return rc;
        }
    }
    ffi::SQLITE_OK
}

fn failure(path: &str, error: impl Display) -> Error {
    Error::new(ffi::SQLITE_ERROR, format!("parquet: {path}: {error}"))
}

fn open(path: &str) -> Result<(File, ArrowReaderMetadata)> {
    let file = File::open(path).map_err(|error| failure(path, error))?;
    let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
        .map_err(|error| failure(path, error))?;
    Ok((file, metadata))
}

fn reader(
    path: &str,
    file: File,
    metadata: ArrowReaderMetadata,
    columns: &[usize],
    row_groups: Vec<usize>,
) -> Result<ParquetRecordBatchReader> {
    let projection = ProjectionMask::roots(metadata.parquet_schema(), columns.iter().copied());
    ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata)
        .with_projection(projection)
        .with_row_groups(row_groups)
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|error| failure(path, error))
}

/// A module argument as written in SQL, with surrounding quotes removed.
fn dequote(argument: &str) -> String {
    let argument = argument.trim();
    let Some(quote) = argument.chars().next().filter(|c| matches!(c, '\'' | '"')) else {
        return argument.to_owned();
    };
    let inner = argument
        .strip_prefix(quote)
        .and_then(|rest| rest.strip_suffix(quote));
    let Some(inner) = inner else {
        return argument.to_owned();
    };
    inner.replace(&format!("{quote}{quote}"), &quote.to_string())
}

#[cfg(test)]
mod tests {
    use super::dequote;

    #[test]
    fn dequote_strips_quotes_and_unescapes() {
        assert_eq!(dequote("'a.parquet'"), "a.parquet");
        assert_eq!(dequote("\"it\"\"s.parquet\""), "it\"s.parquet");
        assert_eq!(dequote("'it''s.parquet'"), "it's.parquet");
        assert_eq!(dequote(" plain.parquet "), "plain.parquet");
        assert_eq!(dequote("'unterminated"), "'unterminated");
    }
}
