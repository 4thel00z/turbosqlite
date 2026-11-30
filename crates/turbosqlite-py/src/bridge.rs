//! Delivers worker results to an asyncio loop: completions queue up in Rust,
//! one byte on a pipe the loop watches wakes it per burst, and the drain
//! settles every queued future on the loop thread.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use turbosqlite_core::Error;

use crate::errors::sqlite_error;
use crate::values::{self, Output};

static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

pub struct Completion {
    pub future: Py<PyAny>,
    pub outcome: Result<Output, Error>,
}

pub struct Bridge {
    queue: Mutex<Vec<Completion>>,
    armed: AtomicBool,
    read_fd: i32,
    write_fd: i32,
    pub event_loop: Py<PyAny>,
    create_future: Py<PyAny>,
}

fn interrupted() -> bool {
    io::Error::last_os_error().raw_os_error() == Some(libc::EINTR)
}

fn nonblocking_pipe() -> io::Result<(i32, i32)> {
    let mut fds = [0i32; 2];
    // SAFETY: `fds` has room for the two descriptors `pipe` writes.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    for fd in fds {
        // SAFETY: `fd` is a descriptor this function owns.
        let flagged = unsafe {
            libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) == 0
                && libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) == 0
        };
        if flagged {
            continue;
        }
        let err = io::Error::last_os_error();
        // SAFETY: both descriptors are this function's and are closed once.
        unsafe {
            libc::close(fds[0]);
            libc::close(fds[1]);
        }
        return Err(err);
    }
    Ok((fds[0], fds[1]))
}

pub fn running_loop(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    let get_running_loop = GET_RUNNING_LOOP.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        Ok(py.import("asyncio")?.getattr("get_running_loop")?.unbind())
    })?;
    get_running_loop.bind(py).call0()
}

impl Bridge {
    /// A bridge to the running loop, its pipe registered with `add_reader`.
    pub fn attach(py: Python<'_>) -> PyResult<Arc<Self>> {
        let event_loop = running_loop(py)?;
        let (read_fd, write_fd) = nonblocking_pipe()?;
        let bridge = Arc::new(Self {
            queue: Mutex::new(Vec::new()),
            armed: AtomicBool::new(false),
            read_fd,
            write_fd,
            create_future: event_loop.getattr(intern!(py, "create_future"))?.unbind(),
            event_loop: event_loop.clone().unbind(),
        });
        let drain = Drain {
            bridge: Arc::downgrade(&bridge),
        };
        event_loop.call_method1(intern!(py, "add_reader"), (read_fd, drain))?;
        Ok(bridge)
    }

    pub fn create_future<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.create_future.bind(py).call0()
    }

    pub fn detach_reader(&self, py: Python<'_>) {
        let _ = self
            .event_loop
            .bind(py)
            .call_method1(intern!(py, "remove_reader"), (self.read_fd,));
    }

    /// Any thread, no interpreter needed: queue, then ring on idle to armed.
    pub fn complete(&self, completion: Completion) {
        self.queue.lock().push(completion);
        if self.armed.swap(true, Ordering::AcqRel) {
            return;
        }
        loop {
            // SAFETY: `write_fd` stays open as long as the bridge lives.
            let n = unsafe { libc::write(self.write_fd, [1u8].as_ptr().cast(), 1) };
            if n >= 0 || !interrupted() {
                return;
            }
        }
    }

    fn quiet(&self) {
        let mut sink = [0u8; 64];
        loop {
            // SAFETY: `sink` has room for `sink.len()` bytes; the read end is non-blocking.
            let n = unsafe { libc::read(self.read_fd, sink.as_mut_ptr().cast(), sink.len()) };
            if n > 0 || (n < 0 && interrupted()) {
                continue;
            }
            return;
        }
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        // SAFETY: both descriptors came from `pipe` and are closed exactly once.
        unsafe {
            libc::close(self.read_fd);
            libc::close(self.write_fd);
        }
    }
}

/// Settles `future` with `result` unless it was cancelled meanwhile.
pub fn settle(py: Python<'_>, future: &Bound<'_, PyAny>, result: PyResult<Py<PyAny>>) {
    let done = future
        .call_method0(intern!(py, "done"))
        .and_then(|done| done.is_truthy())
        .unwrap_or(true);
    if done {
        return;
    }
    let _ = match result {
        Ok(value) => future.call_method1(intern!(py, "set_result"), (value,)),
        Err(err) => future.call_method1(intern!(py, "set_exception"), (err.into_value(py),)),
    };
}

fn deliver(py: Python<'_>, completion: Completion) {
    let result = match completion.outcome {
        Ok(output) => values::into_python(py, output),
        Err(error) => {
            Err(values::parameter_error(&error).unwrap_or_else(|| sqlite_error(py, error)))
        }
    };
    settle(py, completion.future.bind(py), result);
}

#[pyclass]
struct Drain {
    bridge: Weak<Bridge>,
}

#[pymethods]
impl Drain {
    /// Delivers until the queue stays empty, re-checking after disarming so a
    /// push racing the disarm is never lost.
    fn __call__(&self, py: Python<'_>) {
        let Some(bridge) = self.bridge.upgrade() else {
            return;
        };
        bridge.quiet();
        loop {
            let batch = std::mem::take(&mut *bridge.queue.lock());
            if batch.is_empty() {
                bridge.armed.store(false, Ordering::Release);
                if bridge.queue.lock().is_empty() || bridge.armed.swap(true, Ordering::AcqRel) {
                    return;
                }
                continue;
            }
            for completion in batch {
                deliver(py, completion);
            }
        }
    }
}
