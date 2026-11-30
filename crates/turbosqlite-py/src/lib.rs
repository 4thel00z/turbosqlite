//! The `turbosqlite._turbosqlite` extension module.

mod aio;
mod bridge;
mod connection;
mod convert;
mod errors;
mod exec;
mod sync;
mod values;

use pyo3::prelude::*;

#[pymodule]
fn _turbosqlite(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add_function(wrap_pyfunction!(sync::connect, m)?)?;
    m.add_function(wrap_pyfunction!(aio::connect_async, m)?)?;
    m.add_class::<sync::Connection>()?;
    m.add_class::<sync::Statement>()?;
    m.add_class::<aio::AsyncConnection>()?;
    m.add_class::<aio::AsyncStatement>()?;
    m.add("SqliteError", py.get_type::<errors::SqliteError>())?;
    m.add("IntegrityError", py.get_type::<errors::IntegrityError>())?;
    m.add("BusyError", py.get_type::<errors::BusyError>())?;
    m.add(
        "InterruptedError",
        py.get_type::<errors::InterruptedError>(),
    )?;
    m.add("sqlite_version", turbosqlite_core::version())?;
    Ok(())
}
