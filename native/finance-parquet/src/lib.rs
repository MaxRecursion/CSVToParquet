//! Converts CSV and JSON uploads to ZSTD Parquet for the CsvToParquet ASP.NET Core service.
//!
//! Accuracy comes first: every column type is inferred from the whole file (not a sample) and only
//! chosen when every value converts without loss; see [`scalar`]. Speed comes from splitting the
//! input into row-group-sized chunks that are parsed, converted and ZSTD-encoded in parallel on a
//! process-wide thread pool, then written in their original order.
//!
//! The C ABI is versioned through [`fp_abi_version`]. The host refuses to start against a library
//! with a different version, so a stale native binary can never be loaded by mistake.

mod columns;
mod csv;
mod host;
mod json;
mod json_session;
mod pipeline;
mod scalar;
mod schema;
mod session;

use std::{
    ffi::{CStr, c_char},
    fmt::Display,
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
};

use serde::Deserialize;

pub use host::Host;
use json_session::JsonSession;
use session::{CsvSession, Mode, Span};

/// Bumped whenever an exported signature, a struct layout or the options/summary format changes.
pub const ABI_VERSION: i32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// The upload cannot be converted (HTTP 422): malformed syntax, a value that does not fit a
    /// declared type, inconsistent field counts and so on.
    Invalid = 1,
    /// A server-side failure (HTTP 500), such as the host failing to take the output.
    Internal = 2,
    Cancelled = 3,
    /// The request options are unusable (HTTP 400), for example an unknown schema type.
    BadOptions = 4,
}

#[derive(Debug, Clone)]
pub(crate) struct Error {
    pub(crate) kind: Kind,
    pub(crate) message: String,
}

impl Error {
    pub(crate) fn invalid(message: impl Display) -> Self {
        Self { kind: Kind::Invalid, message: message.to_string() }
    }
    pub(crate) fn internal(message: impl Display) -> Self {
        Self { kind: Kind::Internal, message: message.to_string() }
    }
    pub(crate) fn options(message: impl Display) -> Self {
        Self { kind: Kind::BadOptions, message: message.to_string() }
    }
    pub(crate) fn cancelled() -> Self {
        Self { kind: Kind::Cancelled, message: "conversion cancelled".into() }
    }
}

impl From<parquet::errors::ParquetError> for Error {
    fn from(e: parquet::errors::ParquetError) -> Self {
        Error::internal(format!("Parquet writer: {e}"))
    }
}

/// A panic as the conversion's internal error.
pub(crate) fn panic_error(panic: Box<dyn std::any::Any + Send>) -> Error {
    let detail = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("unknown panic");
    Error::internal(format!("native conversion failed: {detail}"))
}

/// Runs `f`, turning a panic into an internal error.
pub(crate) fn guarded<T>(f: impl FnOnce() -> Result<T, Error>) -> Result<T, Error> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|panic| Err(panic_error(panic)))
}

/// The line of byte `offset`: 1 + the line feeds before it.
pub(crate) fn line_of(bytes: &[u8], offset: usize) -> usize {
    1 + memchr::memchr_iter(b'\n', &bytes[..offset.min(bytes.len())]).count()
}

impl From<arrow_schema::ArrowError> for Error {
    fn from(e: arrow_schema::ArrowError) -> Self {
        Error::internal(format!("Arrow: {e}"))
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::internal(format!("I/O: {e}"))
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Options {
    /// ZSTD level 1-22; 3 when absent.
    pub(crate) zstd_level: Option<i32>,
    /// Optional ordered `{ "column": "TYPE" }` object: with schemaMode "exact" (the default) the output holds exactly
    /// these columns in this order; with "expected" it is a guess at every column's inferred type (for CSV the whole
    /// header in order, for JSON every key in order of first appearance, nested types named as the summaries name them).
    pub(crate) schema: Option<serde_json::Map<String, serde_json::Value>>,
    /// "exact" or "expected".
    pub(crate) schema_mode: Option<String>,
    /// CSV field delimiter: a single ASCII character other than a quote or line break; `,` by default.
    pub(crate) delimiter: Option<String>,
    /// Upper bound for rows per row group.
    pub(crate) max_row_group_rows: Option<usize>,
    /// The input's length when known in advance (sessions); only sizes the work units.
    pub(crate) expected_length: Option<u64>,
    /// Sessions: "csv" (the default) or "json".
    pub(crate) format: Option<String>,
}

#[derive(Debug)]
pub(crate) struct Summary {
    pub(crate) rows: u64,
    pub(crate) row_groups: usize,
    pub(crate) columns: Vec<(String, String)>,
}

impl Summary {
    /// The JSON summary. "columns" is left out when the whole summary would not fit in `capacity` bytes with its
    /// NUL (a CSV with thousands of columns), so the caller never receives truncated JSON.
    fn to_json(&self, capacity: usize) -> String {
        let columns: Vec<_> = self
            .columns
            .iter()
            .map(|(name, ty)| serde_json::json!({ "name": name, "type": ty }))
            .collect();
        let full = serde_json::json!({ "rows": self.rows, "rowGroups": self.row_groups, "columns": columns }).to_string();
        if full.len() < capacity {
            return full;
        }
        serde_json::json!({ "rows": self.rows, "rowGroups": self.row_groups }).to_string()
    }
}

/// Input formats; values are part of the C ABI.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Format {
    Json = 0,
    Csv = 1,
}

fn writer_config(options: &Options) -> Result<pipeline::WriterConfig, Error> {
    let level = options.zstd_level.unwrap_or(3);
    if !(1..=22).contains(&level) {
        return Err(Error::options("ZSTD level must be between 1 and 22"));
    }
    Ok(pipeline::WriterConfig {
        level,
        max_row_group_rows: options.max_row_group_rows.unwrap_or(pipeline::DEFAULT_ROW_GROUP_ROWS).max(1),
    })
}

/// A CSV session's options, checked.
pub(crate) fn session_options(options: &Options) -> Result<session::Options, Error> {
    let writer = writer_config(options)?;
    let delimiter = match options.delimiter.as_deref() {
        None => b',',
        Some(d) if d.len() == 1 && !matches!(d.as_bytes()[0], b'"' | b'\r' | b'\n') && d.is_ascii() => d.as_bytes()[0],
        Some(_) => return Err(Error::options("the delimiter must be one ASCII character other than a quote or line break")),
    };
    let mode = match options.schema_mode.as_deref() {
        None | Some("exact") => Mode::Exact,
        Some("expected") => Mode::Expected,
        Some(_) => return Err(Error::options("schemaMode must be \"exact\" or \"expected\"")),
    };
    Ok(session::Options {
        delimiter,
        level: writer.level,
        max_rows: writer.max_row_group_rows,
        mode,
        schema: options.schema.as_ref().map(schema::parse).transpose()?,
        expected_length: options.expected_length.unwrap_or(0),
    })
}

/// A JSON session's options, checked. An expected schema naming types inference never gives is ignored.
pub(crate) fn json_options(options: &Options) -> Result<json_session::Options, Error> {
    if options.delimiter.is_some() {
        return Err(Error::options("a delimiter only applies to CSV"));
    }
    let writer = writer_config(options)?;
    let mode = match options.schema_mode.as_deref() {
        None | Some("exact") => Mode::Exact,
        Some("expected") => Mode::Expected,
        Some(_) => return Err(Error::options("schemaMode must be \"exact\" or \"expected\"")),
    };
    let schema = match &options.schema {
        None => None,
        Some(map) if mode == Mode::Expected => schema::parse_expected(map)?,
        Some(map) => Some(schema::parse(map)?),
    };
    Ok(json_session::Options {
        level: writer.level,
        max_rows: writer.max_row_group_rows,
        mode,
        schema,
        expected_length: options.expected_length.unwrap_or(0),
    })
}

/// A conversion fed piece by piece: CSV or JSON. Used by one thread at a time.
pub struct Session(SessionKind);

enum SessionKind {
    Csv(CsvSession),
    Json(JsonSession),
}

impl Session {
    pub(crate) fn open(options: &Options, hint: u64) -> Result<Session, Error> {
        Ok(Session(match options.format.as_deref() {
            None | Some("csv") => SessionKind::Csv(CsvSession::open(session_options(options)?, hint)),
            Some("json") => SessionKind::Json(JsonSession::open(json_options(options)?, hint)),
            Some(_) => return Err(Error::options("unknown input format")),
        }))
    }

    pub(crate) fn feed(&mut self, data: Span, host: Host) -> Result<(), Error> {
        match &mut self.0 {
            SessionKind::Csv(s) => s.feed(data, host),
            SessionKind::Json(s) => s.feed(data, host),
        }
    }

    pub(crate) fn finish(&mut self, data: Span, host: Host) -> Result<Summary, Error> {
        match &mut self.0 {
            SessionKind::Csv(s) => s.finish(data, host),
            SessionKind::Json(s) => s.finish(data, host),
        }
    }
}

/// Converts a whole input held in memory, writing the Parquet file through `host`: a session fed once.
pub(crate) fn convert_bytes(data: Span, format: Format, options: &Options, host: Host) -> Result<Summary, Error> {
    let length = data.len() as u64;
    match format {
        Format::Csv => CsvSession::open(session_options(options)?, length).finish(data, host),
        Format::Json => JsonSession::open(json_options(options)?, length).finish(data, host),
    }
}

/// Writes `text` into the caller's buffer, NUL-terminated and cut at a character boundary.
fn set_message(message: *mut c_char, capacity: usize, text: &str) {
    if !message.is_null() && capacity > 0 {
        let size = text.floor_char_boundary((capacity - 1).min(text.len()));
        unsafe {
            ptr::copy_nonoverlapping(text.as_ptr(), message.cast(), size);
            *message.add(size) = 0;
        }
    }
}

fn report<T>(result: Result<T, Error>, message: *mut c_char, capacity: usize, ok: impl FnOnce(T) -> String) -> i32 {
    match result {
        Ok(value) => {
            set_message(message, capacity, &ok(value));
            0
        }
        Err(e) => {
            set_message(message, capacity, &e.message);
            e.kind as i32
        }
    }
}

/// # Safety
/// `options` must be null or a NUL-terminated string.
unsafe fn parse_options(options: *const c_char) -> Result<Options, Error> {
    if options.is_null() {
        return Ok(Options::default());
    }
    let text = unsafe { CStr::from_ptr(options) }.to_str().map_err(|_| Error::options("options is not UTF-8"))?;
    serde_json::from_str(text).map_err(|e| Error::options(format!("options: {e}")))
}

/// # Safety
/// `data` must be null only when `length` is 0 and readable for `length` bytes.
unsafe fn input(data: *const u8, length: u64) -> Result<Span, Error> {
    if length > usize::MAX as u64 {
        return Err(Error::invalid("the upload is too large for this process"));
    }
    if data.is_null() && length > 0 {
        return Err(Error::options("missing input"));
    }
    Ok(unsafe { Span::new(data, length as usize) })
}

/// The ABI version of this library. The host checks it before any other call.
#[unsafe(no_mangle)]
pub extern "C" fn fp_abi_version() -> i32 {
    ABI_VERSION
}

/// Sizes the process-wide worker pool shared by every conversion. Takes effect only before the first
/// conversion; `threads <= 0` means one per logical CPU. Returns the pool's actual size.
#[unsafe(no_mangle)]
pub extern "C" fn fp_configure(threads: i32) -> i32 {
    catch_unwind(|| pipeline::configure(threads.max(0) as usize) as i32).unwrap_or(-1)
}

/// Converts `length` bytes of UTF-8 CSV (`format` 1) or JSON (`format` 0) held in memory to ZSTD Parquet, written
/// through `host` (see `Host`).
///
/// Returns 0 on success, 1 for input that cannot be converted, 2 for a server-side failure, 3 when cancelled and 4
/// for unusable options. On success `message` receives a JSON summary
/// (`{"rows":..,"rowGroups":..,"columns":[{"name":..,"type":..}]}`, without "columns" when that would not fit in
/// `capacity`), otherwise the error text, truncated to fit.
///
/// # Safety
/// `data` must be readable for `length` bytes and unchanged during the call; `options` null or a NUL-terminated
/// string; `host` a valid `Host` whose callbacks may be invoked on the calling thread during the call; a non-null
/// `message` writable for `capacity` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fp_convert_v3(
    data: *const u8,
    length: u64,
    format: i32,
    options: *const c_char,
    host: *const Host,
    message: *mut c_char,
    capacity: usize,
) -> i32 {
    let result = guarded(|| {
        let options = unsafe { parse_options(options) }?;
        let host = unsafe { Host::read(host) }?;
        let data = unsafe { input(data, length) }?;
        let format = match format {
            0 => Format::Json,
            1 => Format::Csv,
            _ => return Err(Error::options("unknown input format")),
        };
        convert_bytes(data, format, &options, host)
    });
    report(result, message, capacity, |s| s.to_json(capacity))
}

/// Opens a session with `options` (as for `fp_convert_v3`, plus `format` ("csv", the default, or "json"),
/// `schemaMode` and `expectedLength`).
///
/// # Safety
/// `options` null or a NUL-terminated string; `session` writable; a non-null `message` writable for `capacity`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fp_session_open(
    options: *const c_char,
    session: *mut *mut Session,
    message: *mut c_char,
    capacity: usize,
) -> i32 {
    if session.is_null() {
        set_message(message, capacity, "missing session");
        return Kind::BadOptions as i32;
    }
    unsafe { *session = ptr::null_mut() };
    let result = guarded(|| {
        let options = unsafe { parse_options(options) }?;
        Session::open(&options, 0)
    });
    report(result, message, capacity, |s| {
        unsafe { *session = Box::into_raw(Box::new(s)) };
        String::new()
    })
}

/// Feeds the input received so far: `data` points at its first byte and `length` bytes are readable. The address may
/// change between calls, but every byte passed must stay readable at every address it was passed at, and unchanged,
/// until `fp_session_close`. Returns 0, or a failure that is final (the session stays failed).
///
/// # Safety
/// `session` from `fp_session_open`, used by one thread at a time; `data`, `host` and `message` as above.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fp_session_feed(
    session: *mut Session,
    data: *const u8,
    length: u64,
    host: *const Host,
    message: *mut c_char,
    capacity: usize,
) -> i32 {
    let Some(session) = (unsafe { session.as_mut() }) else {
        set_message(message, capacity, "missing session");
        return Kind::BadOptions as i32;
    };
    let result = guarded(|| {
        let host = unsafe { Host::read(host) }?;
        let data = unsafe { input(data, length) }?;
        session.feed(data, host)
    });
    report(result, message, capacity, |()| String::new())
}

/// Takes the complete input and finishes: returns like `fp_convert_v3`.
///
/// # Safety
/// As for `fp_session_feed`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fp_session_finish(
    session: *mut Session,
    data: *const u8,
    length: u64,
    host: *const Host,
    message: *mut c_char,
    capacity: usize,
) -> i32 {
    let Some(session) = (unsafe { session.as_mut() }) else {
        set_message(message, capacity, "missing session");
        return Kind::BadOptions as i32;
    };
    let result = guarded(|| {
        let host = unsafe { Host::read(host) }?;
        let data = unsafe { input(data, length) }?;
        session.finish(data, host)
    });
    report(result, message, capacity, |s| s.to_json(capacity))
}

/// Releases a session, whatever happened, once its tasks have stopped. Never calls the host.
///
/// # Safety
/// `session` null or from `fp_session_open`, not used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fp_session_close(session: *mut Session) {
    if !session.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(unsafe { Box::from_raw(session) })));
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use std::ffi::c_void;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::{
        fs,
        fs::File,
        path::PathBuf,
        sync::atomic::{AtomicUsize, Ordering},
    };

    static NEXT: AtomicUsize = AtomicUsize::new(0);

    /// What a test host received.
    #[derive(Default)]
    pub(crate) struct Received {
        pub(crate) bytes: Vec<u8>,
        pub(crate) begins: usize,
        pub(crate) begin_rows: i64,
        pub(crate) begin_columns: String,
        pub(crate) drops: usize,
        pub(crate) drops_after_begin: usize,
        pub(crate) before_begin: usize,
    }

    unsafe extern "C" fn write(ctx: *mut c_void, data: *const u8, n: usize) -> i32 {
        let r = unsafe { &mut *(ctx as *mut Received) };
        if data.is_null() && n == 0 {
            r.drops += 1;
            if r.begins > 0 {
                r.drops_after_begin += 1;
            }
            r.bytes.clear();
            return 0;
        }
        if r.begins == 0 {
            r.before_begin += n;
        }
        r.bytes.extend_from_slice(unsafe { std::slice::from_raw_parts(data, n) });
        0
    }

    unsafe extern "C" fn begin(ctx: *mut c_void, columns: *const c_char, rows: i64) -> i32 {
        let r = unsafe { &mut *(ctx as *mut Received) };
        r.begins += 1;
        r.begin_rows = rows;
        r.begin_columns = unsafe { CStr::from_ptr(columns) }.to_str().unwrap().to_string();
        0
    }

    pub(crate) fn host_for(r: &mut Received) -> Host {
        Host {
            struct_size: std::mem::size_of::<Host>() as i32,
            reserved: 0,
            context: r as *mut Received as *mut c_void,
            write: Some(write),
            begin: Some(begin),
            is_cancelled: None,
        }
    }

    pub(crate) struct Scratch(pub(crate) PathBuf);

    impl Scratch {
        pub(crate) fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "finance-parquet-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        pub(crate) fn convert(&self, data: &[u8], format: Format, options: &str) -> Result<Summary, Error> {
            let output = self.0.join("output.parquet");
            let _ = fs::remove_file(&output);
            let options: Options = serde_json::from_str(options).unwrap();
            let mut received = Received::default();
            let host = host_for(&mut received);
            let result = convert_bytes(unsafe { Span::new(data.as_ptr(), data.len()) }, format, &options, host);
            assert_eq!(received.drops_after_begin, 0);
            if result.is_ok() {
                assert_eq!(received.begins, 1);
                fs::write(&output, &received.bytes).unwrap();
            }
            result
        }

        pub(crate) fn batches(&self) -> Vec<arrow_array::RecordBatch> {
            let file = File::open(self.0.join("output.parquet")).unwrap();
            ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .build()
                .unwrap()
                .map(Result::unwrap)
                .collect()
        }

        pub(crate) fn table(&self) -> arrow_array::RecordBatch {
            let batches = self.batches();
            let schema = batches
                .first()
                .map(|b| b.schema())
                .unwrap_or_else(|| {
                    let file = File::open(self.0.join("output.parquet")).unwrap();
                    ParquetRecordBatchReaderBuilder::try_new(file).unwrap().schema().clone()
                });
            arrow_array::RecordBatch::try_new(
                schema.clone(),
                (0..schema.fields().len())
                    .map(|c| {
                        let parts: Vec<&dyn arrow_array::Array> = batches.iter().map(|b| b.column(c).as_ref()).collect();
                        if parts.is_empty() {
                            arrow_array::new_empty_array(schema.field(c).data_type())
                        } else {
                            arrow_select::concat::concat(&parts).unwrap()
                        }
                    })
                    .collect(),
            )
            .unwrap()
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
