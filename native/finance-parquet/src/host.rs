//! The host's callbacks (C ABI) and the output written through them.
//!
//! The library never touches files: the host receives the Parquet bytes through `write`, learns through `begin` when
//! the output can no longer fail because of the data, and is asked through `is_cancelled` whether to stop. Every
//! callback runs on the thread that made the current library call, and only during that call.

use std::{
    cell::Cell,
    ffi::{c_char, c_void},
    io,
    sync::Arc,
};

use crate::Error;

pub(crate) type WriteFn = unsafe extern "C" fn(*mut c_void, *const u8, usize) -> i32;
pub(crate) type BeginFn = unsafe extern "C" fn(*mut c_void, *const c_char, i64) -> i32;
pub(crate) type CancelFn = unsafe extern "C" fn(*mut c_void) -> i32;

/// `fp_host` in the C ABI.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Host {
    pub struct_size: i32,
    pub reserved: i32,
    pub context: *mut c_void,
    /// Receives the file in order. `data == NULL && length == 0` means: drop everything written so far, the file
    /// starts again (only before `begin`, when an expected schema turned out wrong).
    pub write: Option<WriteFn>,
    /// Called once, before the first byte that can no longer be dropped, with the columns as
    /// `[{"name":..,"type":..}]` and the row count. May be absent.
    pub begin: Option<BeginFn>,
    /// Non-zero once the request is cancelled. May be absent.
    pub is_cancelled: Option<CancelFn>,
}

impl Host {
    /// Checks a host passed by the caller.
    ///
    /// # Safety
    /// `host` must be null or point to a readable `Host` of at least `struct_size` bytes.
    pub(crate) unsafe fn read(host: *const Host) -> Result<Host, Error> {
        if host.is_null() {
            return Err(Error::options("missing or incompatible host callbacks"));
        }
        let size = unsafe { std::ptr::addr_of!((*host).struct_size).read_unaligned() };
        if size < std::mem::size_of::<Host>() as i32 {
            return Err(Error::options("missing or incompatible host callbacks"));
        }
        let h = unsafe { host.read_unaligned() };
        if h.write.is_none() {
            return Err(Error::options("missing or incompatible host callbacks"));
        }
        Ok(h)
    }
}

pub(crate) const WRITE_FAILED: &str = "the host could not write the Parquet output";

/// The output of one conversion: the host of the current call and what was written through it.
///
/// It is only ever used on the thread of the current library call (the Parquet writer that holds it is driven by
/// that thread alone), which is what makes the `Send`/`Sync` below sound despite the `Cell`s.
pub(crate) struct Output {
    host: Cell<Option<Host>>,
    written: Cell<u64>,
    failed: Cell<bool>,
    begun: Cell<bool>,
}

unsafe impl Send for Output {}
unsafe impl Sync for Output {}

impl Output {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { host: Cell::new(None), written: Cell::new(0), failed: Cell::new(false), begun: Cell::new(false) })
    }

    /// The host of the call in progress; `None` between calls, so nothing can reach a host that is gone.
    pub(crate) fn set_host(&self, host: Option<Host>) {
        self.host.set(host);
    }

    pub(crate) fn cancelled(&self) -> bool {
        match self.host.get() {
            Some(Host { is_cancelled: Some(f), context, .. }) => unsafe { f(context) != 0 },
            _ => false,
        }
    }

    fn send(&self, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let ok = match self.host.get() {
            Some(Host { write: Some(f), context, .. }) => unsafe { f(context, data.as_ptr(), data.len()) == 0 },
            _ => false,
        };
        if !ok {
            self.failed.set(true);
            return Err(io::Error::other(WRITE_FAILED));
        }
        self.written.set(self.written.get() + data.len() as u64);
        Ok(())
    }

    /// Tells the host to drop what was written: the file starts again.
    pub(crate) fn restart(&self) -> Result<(), Error> {
        if self.written.get() > 0 {
            let ok = match self.host.get() {
                Some(Host { write: Some(f), context, .. }) => unsafe { f(context, std::ptr::null(), 0) == 0 },
                _ => false,
            };
            if !ok {
                return Err(Error::internal(WRITE_FAILED));
            }
        }
        self.written.set(0);
        Ok(())
    }

    /// From here on the output can fail only for internal reasons.
    pub(crate) fn begin(&self, columns: &[(String, String)], rows: u64) -> Result<(), Error> {
        if self.begun.replace(true) {
            return Ok(());
        }
        let json = serde_json::Value::Array(
            columns.iter().map(|(name, ty)| serde_json::json!({ "name": name, "type": ty })).collect(),
        )
        .to_string();
        let mut text = json.into_bytes();
        text.push(0);
        let ok = match self.host.get() {
            Some(Host { begin: Some(f), context, .. }) => unsafe { f(context, text.as_ptr().cast(), rows as i64) == 0 },
            Some(_) => true,
            None => false,
        };
        if ok { Ok(()) } else { Err(Error::internal("the host stopped the conversion")) }
    }

    /// The error to report for a failure of the Parquet writer: a failed host write, or the writer's own.
    pub(crate) fn writer_error(&self, e: impl Into<Error>) -> Error {
        if self.failed.get() { Error::internal(WRITE_FAILED) } else { e.into() }
    }
}

/// `io::Write` into the host, buffered. Dropping it discards the buffer: nothing reaches the host outside a call.
pub(crate) struct Sink {
    output: Arc<Output>,
    buffer: Vec<u8>,
}

const SINK_BUFFER: usize = 1 << 20;

impl Sink {
    pub(crate) fn new(output: Arc<Output>) -> Self {
        Self { output, buffer: Vec::with_capacity(SINK_BUFFER) }
    }
}

impl io::Write for Sink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.buffer.len() + data.len() > SINK_BUFFER {
            self.flush()?;
        }
        if data.len() >= SINK_BUFFER {
            self.output.send(data)?;
        } else {
            self.buffer.extend_from_slice(data);
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let result = self.output.send(&self.buffer);
        self.buffer.clear();
        result
    }
}
