mod csv_input;
mod json;
mod schema;

use std::{
    ffi::{CStr, c_char, c_void},
    fmt::Display,
    fs::File,
    io::BufWriter,
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    ptr,
};

use arrow_array::RecordBatchReader;
use memmap2::Mmap;
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};

const BATCH_SIZE: usize = 8192;
type CancelFn = extern "C" fn(*mut c_void) -> i32;

#[derive(Clone, Copy)]
pub(crate) struct Cancellation {
    callback: Option<CancelFn>,
    context: *mut c_void,
}
impl Cancellation {
    fn requested(self) -> bool {
        self.callback.is_some_and(|f| f(self.context) != 0)
    }
    fn check(self) -> Result<(), Error> {
        if self.requested() {
            Err(Error(3, "conversion cancelled".into()))
        } else {
            Ok(())
        }
    }
}

#[derive(Debug)]
pub(crate) struct Error(i32, String);
impl Error {
    fn invalid(message: impl Display) -> Self {
        Self(1, message.to_string())
    }
    fn internal(message: impl Display) -> Self {
        Self(2, message.to_string())
    }
}

fn write_batches(
    reader: impl RecordBatchReader,
    output: &Path,
    level: ZstdLevel,
    cancel: Cancellation,
) -> Result<(), Error> {
    cancel.check()?;
    let file = File::create_new(output).map_err(Error::internal)?;
    let props = WriterProperties::builder()
        .set_writer_version(parquet::file::properties::WriterVersion::PARQUET_2_0)
        .set_dictionary_page_size_limit(16 * 1024)
        .set_compression(Compression::ZSTD(level))
        .set_max_row_group_row_count(Some(122_880))
        .build();
    let mut writer = ArrowWriter::try_new(BufWriter::new(file), reader.schema(), Some(props))
        .map_err(Error::internal)?;
    for batch in reader {
        cancel.check()?;
        writer
            .write(&batch.map_err(Error::invalid)?)
            .map_err(Error::internal)?;
    }
    cancel.check()?;
    writer.close().map_err(Error::internal)?;
    Ok(())
}

fn convert(
    input: &Path,
    output: &Path,
    format: i32,
    schema: Option<&str>,
    level: i32,
    cancel: Cancellation,
    batch_size: usize,
) -> Result<(), Error> {
    cancel.check()?;
    let schema = schema.map(schema::parse).transpose()?;
    let level = ZstdLevel::try_new(level).map_err(Error::invalid)?;
    let file = File::open(input).map_err(Error::internal)?;
    if file.metadata().map_err(Error::internal)?.len() == 0 {
        return Err(Error::invalid("empty input"));
    }
    // The HTTP host owns the closed upload and holds its path unchanged until this call ends.
    // Mapping avoids a second full-size byte buffer, including for base64 uploads.
    let bytes = unsafe { Mmap::map(&file) }.map_err(Error::internal)?;
    match format {
        0 => write_batches(
            json::reader(&bytes, schema, cancel, batch_size)?,
            output,
            level,
            cancel,
        ),
        1 | 2 => write_batches(
            csv_input::reader(&bytes, format == 2, schema, cancel, batch_size)?,
            output,
            level,
            cancel,
        ),
        _ => Err(Error::invalid("unknown input format")),
    }
}

/// Convert an immutable UTF-8 input file to a new ZSTD Parquet file.
///
/// # Safety
/// Paths and optional schema must be valid, NUL-terminated UTF-8 strings for this call.
/// The input file must not change while mapped. The caller owns both paths and must remove
/// the output on failure. The optional cancellation callback and context must remain valid
/// for synchronous invocation. A non-null error buffer must be writable for its capacity.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fp_convert(
    input: *const c_char,
    output: *const c_char,
    format: i32,
    schema: *const c_char,
    level: i32,
    is_cancelled: Option<CancelFn>,
    context: *mut c_void,
    error: *mut c_char,
    capacity: usize,
) -> i32 {
    let cancel = Cancellation {
        callback: is_cancelled,
        context,
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        if input.is_null() || output.is_null() {
            return Err(Error::invalid("missing file path"));
        }
        let input = unsafe { CStr::from_ptr(input) }
            .to_str()
            .map_err(Error::invalid)?;
        let output = unsafe { CStr::from_ptr(output) }
            .to_str()
            .map_err(Error::invalid)?;
        let schema = if schema.is_null() {
            None
        } else {
            Some(
                unsafe { CStr::from_ptr(schema) }
                    .to_str()
                    .map_err(Error::invalid)?,
            )
        };
        let result = convert(
            Path::new(input),
            Path::new(output),
            format,
            schema,
            level,
            cancel,
            BATCH_SIZE,
        );
        cancel.check()?;
        result
    }))
    .unwrap_or_else(|_| Err(Error::internal("native conversion failed")));
    let (code, message) = match result {
        Ok(()) => (0, String::new()),
        Err(Error(code, message)) => (code, message),
    };
    if !error.is_null() && capacity > 0 {
        let size = message.floor_char_boundary((capacity - 1).min(message.len()));
        unsafe {
            ptr::copy_nonoverlapping(message.as_ptr(), error.cast(), size);
            *error.add(size) = 0;
        }
    }
    code
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Decimal128Array};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicUsize, Ordering},
    };

    static NEXT: AtomicUsize = AtomicUsize::new(0);
    struct Scratch(PathBuf);
    impl Scratch {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "finance-parquet-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn run(&self, data: &[u8], format: i32, schema: Option<&str>) -> Result<usize, Error> {
            let input = self.0.join("input");
            let output = self.0.join("output");
            fs::write(&input, data).unwrap();
            convert(
                &input,
                &output,
                format,
                schema,
                3,
                Cancellation {
                    callback: None,
                    context: ptr::null_mut(),
                },
                2,
            )?;
            let builder =
                ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap()).unwrap();
            Ok(builder.metadata().file_metadata().num_rows() as usize)
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn exact_money_and_nulls() {
        let temp = Scratch::new();
        let count = temp
            .run(
                br#"[{"v":123456789123456789.123456},{"v":null}]"#,
                0,
                Some(r#"{"v":"DECIMAL(38,6)"}"#),
            )
            .unwrap();
        assert_eq!(count, 2);
        let mut reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(temp.0.join("output")).unwrap())
                .unwrap()
                .build()
                .unwrap();
        let batch = reader.next().unwrap().unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(values.value(0), 123456789123456789123456);
        assert!(values.is_null(1));
    }

    #[test]
    fn infers_csv_json_and_wrapped_base64() {
        assert_eq!(
            Scratch::new()
                .run(b"id,name\n1,\"a,b\"\n", 1, None)
                .unwrap(),
            1
        );
        assert_eq!(
            Scratch::new()
                .run(b"aWQs\nbmFtZQoxLGFiYwo=", 2, None)
                .unwrap(),
            1
        );
        assert_eq!(
            Scratch::new()
                .run(
                    b"{\"id\":1,\"nested\":{\"k\":2}}\n{\"id\":2,\"nested\":null}\n",
                    0,
                    None
                )
                .unwrap(),
            2
        );
        assert_eq!(
            Scratch::new()
                .run(b"[]", 0, Some(r#"{"id":"INTEGER"}"#))
                .unwrap(),
            0
        );
    }

    #[test]
    fn rejects_malformed_data() {
        for data in [b"[{},]".as_slice(), b"{}{}", b"[1]", b"[{}"] {
            assert!(
                Scratch::new()
                    .run(data, 0, Some(r#"{"id":"INTEGER"}"#))
                    .is_err()
            );
        }
        assert!(Scratch::new().run(b"not%base64!", 2, None).is_err());
    }

    #[test]
    fn cancels_while_writing_batches() {
        extern "C" fn probe(context: *mut c_void) -> i32 {
            let checks = unsafe { &*(context as *const AtomicUsize) };
            i32::from(checks.fetch_add(1, Ordering::Relaxed) >= 8)
        }

        let temp = Scratch::new();
        let input = temp.0.join("input");
        let output = temp.0.join("output");
        fs::write(&input, format!("id\n{}", "1\n".repeat(2048))).unwrap();
        let checks = AtomicUsize::new(0);
        let result = convert(
            &input,
            &output,
            1,
            Some(r#"{"id":"INTEGER"}"#),
            3,
            Cancellation {
                callback: Some(probe),
                context: (&checks as *const AtomicUsize).cast_mut().cast(),
            },
            2,
        );
        assert_eq!(result.unwrap_err().0, 3);
        assert!(output.exists());
    }

    #[test]
    fn cancelled_before_opening_input() {
        extern "C" fn cancelled(_: *mut c_void) -> i32 {
            1
        }
        let result = convert(
            Path::new("absent"),
            Path::new("unused"),
            1,
            None,
            3,
            Cancellation {
                callback: Some(cancelled),
                context: ptr::null_mut(),
            },
            32,
        );
        assert_eq!(result.unwrap_err().0, 3);
    }
}
