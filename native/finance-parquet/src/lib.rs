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
mod json;
mod pipeline;
mod scalar;
mod schema;

use std::{
    ffi::{CStr, c_char, c_void},
    fmt::Display,
    fs::File,
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    ptr,
    sync::atomic::{AtomicBool, Ordering},
};

use memmap2::Mmap;
use serde::Deserialize;

/// Bumped whenever an exported signature or the options/summary format changes.
pub const ABI_VERSION: i32 = 2;

type CancelFn = extern "C" fn(*mut c_void) -> i32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// The upload cannot be converted (HTTP 422): malformed syntax, a value that does not fit a
    /// declared type, inconsistent field counts and so on.
    Invalid = 1,
    /// A server-side failure (HTTP 500), such as an I/O error writing the output.
    Internal = 2,
    Cancelled = 3,
    /// The request options are unusable (HTTP 400), for example an unknown schema type.
    BadOptions = 4,
}

#[derive(Debug)]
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

/// Cancellation as seen by the converter. Only the calling thread invokes the host callback; worker
/// threads read the flag it sets, so they never call back into the host runtime.
pub(crate) struct Cancel {
    callback: Option<CancelFn>,
    context: *mut c_void,
    flag: AtomicBool,
}

impl Cancel {
    #[cfg(test)]
    pub(crate) fn none() -> Self {
        Self { callback: None, context: ptr::null_mut(), flag: AtomicBool::new(false) }
    }

    /// Asks the host whether the request was cancelled. Call from the calling thread only.
    pub(crate) fn poll(&self) -> bool {
        if !self.flag.load(Ordering::Relaxed) && self.callback.is_some_and(|f| f(self.context) != 0) {
            self.flag.store(true, Ordering::Relaxed);
        }
        self.flag.load(Ordering::Relaxed)
    }

    pub(crate) fn check(&self) -> Result<(), Error> {
        if self.poll() { Err(Error::cancelled()) } else { Ok(()) }
    }

    pub(crate) fn flag(&self) -> &AtomicBool {
        &self.flag
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Options {
    /// ZSTD level 1-22; 3 when absent.
    pub(crate) zstd_level: Option<i32>,
    /// Optional ordered `{ "column": "TYPE" }` object. When present, the output holds exactly these
    /// columns in this order and nothing is inferred.
    pub(crate) schema: Option<serde_json::Map<String, serde_json::Value>>,
    /// CSV field delimiter: a single ASCII character other than a quote or line break; `,` by default.
    pub(crate) delimiter: Option<String>,
    /// Upper bound for rows per row group; chunks are sized by bytes and this caps them further.
    pub(crate) max_row_group_rows: Option<usize>,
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

pub(crate) fn convert_file(
    input: &Path,
    output: &Path,
    format: Format,
    options: &Options,
    cancel: &Cancel,
) -> Result<Summary, Error> {
    cancel.check()?;
    let level = options.zstd_level.unwrap_or(3);
    if !(1..=22).contains(&level) {
        return Err(Error::options("ZSTD level must be between 1 and 22"));
    }
    let schema = options.schema.as_ref().map(schema::parse).transpose()?;
    let file = File::open(input)?;
    if file.metadata()?.len() == 0 {
        return Err(Error::invalid("the upload is empty"));
    }
    // The host owns the closed upload and keeps it unchanged until this call returns. Mapping it
    // avoids holding a second copy of a multi-hundred-megabyte body on the heap.
    let bytes = unsafe { Mmap::map(&file) }?;
    let writer = pipeline::WriterConfig {
        level,
        max_row_group_rows: options.max_row_group_rows.unwrap_or(pipeline::DEFAULT_ROW_GROUP_ROWS).max(1),
    };
    match format {
        Format::Csv => {
            let delimiter = match options.delimiter.as_deref() {
                None => b',',
                Some(d) if d.len() == 1 && !matches!(d.as_bytes()[0], b'"' | b'\r' | b'\n') && d.is_ascii() => {
                    d.as_bytes()[0]
                }
                Some(_) => return Err(Error::options("the delimiter must be one ASCII character other than a quote or line break")),
            };
            csv::convert(&bytes, delimiter, schema, output, &writer, cancel)
        }
        Format::Json => {
            if options.delimiter.is_some() {
                return Err(Error::options("a delimiter only applies to CSV"));
            }
            json::convert(&bytes, schema, output, &writer, cancel)
        }
    }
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

/// Converts an immutable UTF-8 input file into a new ZSTD Parquet file.
///
/// Returns 0 on success, 1 for input that cannot be converted, 2 for a server-side failure,
/// 3 when cancelled and 4 for unusable options. On success `message` receives a JSON summary
/// (`{"rows":..,"rowGroups":..,"columns":[{"name":..,"type":..}]}`, without "columns" when that would not fit in
/// `capacity`), otherwise the error text, truncated to fit.
///
/// # Safety
/// `input`, `output` and `options` (which may be null) must be valid NUL-terminated UTF-8 strings for
/// the duration of the call. The input file must not change while mapped. The caller owns both paths
/// and removes the output on failure. `is_cancelled` and `context` must stay valid for the call and are
/// only ever invoked on the calling thread. A non-null `message` must be writable for `capacity` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fp_convert_v2(
    input: *const c_char,
    output: *const c_char,
    format: i32,
    options: *const c_char,
    is_cancelled: Option<CancelFn>,
    context: *mut c_void,
    message: *mut c_char,
    capacity: usize,
) -> i32 {
    let cancel = Cancel { callback: is_cancelled, context, flag: AtomicBool::new(false) };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let text = |p: *const c_char, what: &str| -> Result<&str, Error> {
            if p.is_null() {
                return Err(Error::options(format!("missing {what}")));
            }
            unsafe { CStr::from_ptr(p) }.to_str().map_err(|_| Error::options(format!("{what} is not UTF-8")))
        };
        let input = text(input, "input path")?;
        let output = text(output, "output path")?;
        let options: Options = if options.is_null() {
            Options::default()
        } else {
            serde_json::from_str(text(options, "options")?).map_err(|e| Error::options(format!("options: {e}")))?
        };
        let format = match format {
            0 => Format::Json,
            1 => Format::Csv,
            _ => return Err(Error::options("unknown input format")),
        };
        let summary = convert_file(Path::new(input), Path::new(output), format, &options, &cancel)?;
        cancel.check()?;
        Ok(summary)
    }))
    .unwrap_or_else(|panic| {
        let detail = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("unknown panic");
        Err(Error::internal(format!("native conversion failed: {detail}")))
    });
    let (code, text) = match result {
        Ok(summary) => (0, summary.to_json(capacity)),
        Err(e) => (e.kind as i32, e.message),
    };
    if !message.is_null() && capacity > 0 {
        let size = text.floor_char_boundary((capacity - 1).min(text.len()));
        unsafe {
            ptr::copy_nonoverlapping(text.as_ptr(), message.cast(), size);
            *message.add(size) = 0;
        }
    }
    code
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicUsize, Ordering},
    };

    static NEXT: AtomicUsize = AtomicUsize::new(0);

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
            let input = self.0.join("input");
            let output = self.0.join("output.parquet");
            let _ = fs::remove_file(&output);
            fs::write(&input, data).unwrap();
            let options: Options = serde_json::from_str(options).unwrap();
            convert_file(&input, &output, format, &options, &Cancel::none())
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
